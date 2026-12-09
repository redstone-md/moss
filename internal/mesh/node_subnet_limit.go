package mesh

import (
	"net/netip"
	"time"

	"github.com/redstone-md/moss/internal/nat"
)

// Neighbors are spread over hosts and subnets. This is the one statement of
// the rule; other comments point here.
//
//   - A dial pass (known peers, tracker seeds and kicks, relay upgrades)
//     takes one record per host, and none into a /24 (IPv4) or /48 (IPv6)
//     that already holds Config.MaxPeersPerSubnet direct sessions and dials
//     in flight.
//   - A node that serves no one (servesOthersLocked) refuses a session it
//     did not choose to dial past the same limit: an inbound one, or a hole
//     punch, at the address the peer names.
//   - Exempt: private, loopback, link-local and carrier-grade NAT addresses
//     (they belong to no subnet), anchors, explicit targets (ConnectToPeer)
//     and the relays of this node's own onion routes and rendezvous while
//     it reaches them, with their sessions, and dials to static peers or by
//     Connect. No existing session is ever closed.
//   - Relayed sessions show no address of their own; relayedPeerCap bounds
//     them, not this rule.

// addrCap counts sessions and dials per address group, a host or a subnet,
// and admits one more only while the group holds fewer than limit. The
// empty group is no group: nothing caps it.
type addrCap struct {
	limit int
	held  map[string]int
}

func (c *addrCap) admits(group string) bool {
	return group == "" || c.held[group] < c.limit
}

func (c *addrCap) add(group string) {
	if group != "" {
		c.held[group]++
	}
}

// subnetOf names the subnet host's address counts against, "" for a host
// that counts against none or is no address. host is a dialHost key.
func subnetOf(host string) string {
	addr, err := netip.ParseAddr(host)
	if err != nil || !eligibleForIPColocationPenalty(host) {
		return ""
	}
	addr = addr.Unmap()
	bits := 48
	if addr.Is4() {
		bits = 24
	}
	prefix, _ := addr.Prefix(bits)
	return prefix.String()
}

// subnetSessionsLocked counts the direct sessions per subnet, those of
// peers spared the limit aside.
func (n *Node) subnetSessionsLocked() *addrCap {
	subnets := &addrCap{limit: n.config.maxPeersPerSubnet(), held: make(map[string]int)}
	for peerID, peer := range n.peers {
		if peer != nil && !peer.relayed && !n.sparedLocked(peerID) {
			subnets.add(subnetOf(dialHost(peer.addr)))
		}
	}
	return subnets
}

// dialSpread is what one dial pass may still add: one dial per host, and
// per subnet the dials that keep its sessions and dials in flight within
// the limit.
type dialSpread struct {
	hosts, subnets *addrCap
}

// dialSpreadLocked starts a pass's spread. A dial counts against its subnet
// while it is in flight and for a handshake timeout after a pass picks its
// host or it fails (hostDials), so consecutive passes cannot each take the
// limit before the dials of the first report.
func (n *Node) dialSpreadLocked(now time.Time) *dialSpread {
	spread := &dialSpread{hosts: &addrCap{limit: 1, held: make(map[string]int)}, subnets: n.subnetSessionsLocked()}
	for host, at := range n.hostDials {
		if now.Sub(at) < n.config.HandshakeTimeout() || n.hostDialInFlight[host] > 0 {
			spread.subnets.add(subnetOf(host))
		}
	}
	return spread
}

// take reports whether a dial to addr fits the pass and counts it when it
// does. exempt spares it the subnet limit.
func (s *dialSpread) take(addr string, exempt bool) bool {
	host, subnet := dialHost(addr), ""
	if !exempt {
		subnet = subnetOf(host)
	}
	if !s.hosts.admits(host) || !s.subnets.admits(subnet) {
		return false
	}
	s.hosts.add(host)
	s.subnets.add(subnet)
	return true
}

// keep returns the addrs of ordered that fit the pass, in order, sparing
// those exempt names the subnet limit.
func (s *dialSpread) keep(ordered []string, exempt map[string]bool) []string {
	kept := ordered[:0]
	for _, addr := range ordered {
		if s.take(addr, exempt[addr]) {
			kept = append(kept, addr)
		}
	}
	return kept
}

// upgradeFitsLocked reports whether a relay upgrade to peerID at addr fits
// the pass's spread and, when it does, counts it in flight at its host.
func (n *Node) upgradeFitsLocked(spread *dialSpread, peerID, addr string, now time.Time) bool {
	if addr == "" {
		return true
	}
	if !spread.take(addr, n.sparedLocked(peerID)) {
		return false
	}
	n.hostDials[dialHost(addr)] = now
	return true
}

// subnetRoomLocked reports whether a session with peerID at addr fits its
// subnet's held sessions, or is spared the limit.
func (n *Node) subnetRoomLocked(peerID, addr string) bool {
	return n.sparedLocked(peerID) || n.subnetSessionsLocked().admits(subnetOf(dialHost(addr)))
}

// subnetRoom reports whether a session with peerID at the address
// discovery knows it by fits its subnet.
func (n *Node) subnetRoom(peerID string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.subnetRoomLocked(peerID, n.knownPeers[peerID].addr)
}

// sparedLocked reports whether peerID is spared the subnet limit: an
// anchor, an explicit target, or a relay this node is reaching for its own
// onion route or rendezvous.
func (n *Node) sparedLocked(peerID string) bool {
	return n.isAnchor(peerID) || n.explicitTargets[peerID] != nil || n.ownRelays[peerID] > 0
}

// reachOwnRelay connects to relay, picked for this node's own onion route
// or rendezvous, sparing it the subnet limit while the attempt runs: the
// route's own subnet rule chose it. The dial, a hole punch and a relay
// upgrade toward it all ask sparedLocked.
func (n *Node) reachOwnRelay(relay string, timeout time.Duration) bool {
	n.mu.Lock()
	if n.ownRelays == nil {
		n.ownRelays = make(map[string]int)
	}
	n.ownRelays[relay]++
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.ownRelays[relay]--; n.ownRelays[relay] <= 0 {
			delete(n.ownRelays, relay)
		}
	}()
	return n.tryDirectConnect(relay, timeout)
}

// admitsLocked is the door a session passes before it takes a slot. An
// allowlist admits only its peers: an empty one admits no one, and nil
// keeps the open substrate; it gates registrations only, and DisallowPeer
// tears down a live session. Past it, a session this node did not choose
// to dial faces the subnet limit (see the rule above): an inbound one, or a
// hole punch, which both ends dial at an address the peer names.
func (n *Node) admitsLocked(peerID, addr string, outbound bool, origin string) bool {
	if n.allowlist != nil {
		if _, ok := n.allowlist[peerID]; !ok {
			n.countInbound("__allowlist_rejected__")
			return false
		}
	}
	chosen := outbound && origin != originHolePunchUDP
	if peer := n.peers[peerID]; chosen || (peer != nil && !peer.relayed) || n.servesOthersLocked() {
		return true
	}
	if !n.subnetRoomLocked(peerID, addr) {
		n.countInbound("__subnet_rejected__")
		return false
	}
	return true
}

// servesOthersLocked reports whether this node relays, or may be picked to
// relay, for others: it consents to onion relaying, is an active supernode,
// or is publicly reachable and so a supernode candidate. Clients land on
// such a node in numbers, many from one carrier's subnet.
func (n *Node) servesOthersLocked() bool {
	return n.supernodeActive || n.natProfile.Load().(nat.Profile).PublicReachable || (n.onion != nil && n.onion.relayConfig().Enabled)
}
