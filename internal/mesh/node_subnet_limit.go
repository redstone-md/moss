package mesh

import (
	"net/netip"
	"time"

	"github.com/redstone-md/moss/internal/nat"
)

// Neighbors are spread over hosts and subnets. Automatic discovery dials one
// record per host in a pass, so a machine with many port records takes one
// slot, and holds at most Config.MaxPeersPerSubnet sessions and dials in one
// /24 (IPv4) or /48 (IPv6), so one rented address block cannot fill a
// node's neighborhood. A node that serves no one refuses inbound sessions
// past the same limit. Private, loopback, link-local and carrier-grade NAT
// addresses belong to no subnet, and anchors count against none.

// addrCap counts sessions and dials per address group, a host or a subnet,
// and admits one more only while the group holds fewer than limit. The
// empty group is no group: nothing caps it.
type addrCap struct {
	limit int
	held  map[string]int
}

func (c addrCap) admits(group string) bool {
	return group == "" || c.held[group] < c.limit
}

func (c addrCap) add(group string) {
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

// subnetSessionsLocked counts the direct sessions per subnet, anchors aside.
func (n *Node) subnetSessionsLocked() addrCap {
	subnets := addrCap{limit: n.config.maxPeersPerSubnet(), held: make(map[string]int)}
	for peerID, peer := range n.peers {
		if peer != nil && !peer.relayed && !n.isAnchor(peerID) {
			subnets.add(subnetOf(dialHost(peer.addr)))
		}
	}
	return subnets
}

// dialSpread is what one dial pass may still add: one dial per host, and
// per subnet the dials that keep its sessions and dials in flight within
// the limit.
type dialSpread struct {
	hosts, subnets addrCap
}

// dialSpreadLocked starts a pass's spread. A dial counts against its subnet
// while it is in flight and for a handshake timeout after a pass picks its
// host or it fails (hostDials), so consecutive passes cannot each take the
// limit before the dials of the first report.
func (n *Node) dialSpreadLocked(now time.Time) dialSpread {
	spread := dialSpread{hosts: addrCap{limit: 1, held: make(map[string]int)}, subnets: n.subnetSessionsLocked()}
	for host, at := range n.hostDials {
		if now.Sub(at) < n.config.HandshakeTimeout() || n.hostDialInFlight[host] > 0 {
			spread.subnets.add(subnetOf(host))
		}
	}
	return spread
}

// take reports whether a dial to addr fits the pass and counts it when it
// does. exempt spares it the subnet limit: an anchor or a static peer.
func (s dialSpread) take(addr string, exempt bool) bool {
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

// admitsLocked is the door a session passes before it takes a slot. An
// allowlist admits only its peers: an empty one admits no one, and nil
// keeps the open substrate; it gates registrations only, and DisallowPeer
// tears down a live session. A node that serves no one admits a new
// unsolicited inbound neighbor only while its subnet holds fewer than the
// limit; the session of a peer it is reaching for itself is solicited, as
// its own dial would be.
func (n *Node) admitsLocked(peerID, addr string, outbound bool) bool {
	if n.allowlist != nil {
		if _, ok := n.allowlist[peerID]; !ok {
			n.countInbound("__allowlist_rejected__")
			return false
		}
	}
	solicited := outbound || n.directIntents[peerID] > 0
	if peer := n.peers[peerID]; solicited || (peer != nil && !peer.relayed) || n.servesOthersLocked() || n.isAnchor(peerID) {
		return true
	}
	if !n.subnetSessionsLocked().admits(subnetOf(dialHost(addr))) {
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

// intendDirect notes a direct connect this node runs to peerID until the
// returned release is called.
func (n *Node) intendDirect(peerID string) (release func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.directIntents == nil {
		n.directIntents = make(map[string]int)
	}
	n.directIntents[peerID]++
	return func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.directIntents[peerID]--; n.directIntents[peerID] <= 0 {
			delete(n.directIntents, peerID)
		}
	}
}
