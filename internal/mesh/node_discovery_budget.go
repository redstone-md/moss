package mesh

import (
	"slices"
	"time"
)

// Automatic discovery grows a useful neighborhood, not all the way to the
// admission ceiling. Explicit contacts, static peers and inbound connections
// retain the hard MaxPeers capacity; existing connections are never trimmed.
// Callers hold n.mu while reading the connection snapshot and reserving dials.
func (n *Node) discoveryDialBudgetLocked() int {
	goal := n.discoveryNeighborGoal()
	neighbors, outbound := 0, 0
	for _, peer := range n.peers {
		if peer != nil {
			neighbors++
			if peer.outbound && !peer.relayed {
				outbound++
			}
		}
	}
	// Inbound peers must not occupy every dial we choose ourselves.
	needed := max(max(goal-neighbors, n.config.GossipSub.DOut-outbound), 0)
	return min(needed, n.discoveryBatchLimitLocked())
}

func (n *Node) discoveryNeighborGoal() int {
	return max(max(n.config.GossipSub.DHigh, n.config.GossipSub.D), max(n.config.GossipSub.DOut, 1))
}

// Direct-outbound repair must not keep adding relayed neighbors: those fill
// neither the outbound floor nor the relay-capable quota. Recheck after the
// direct attempt, since other dials can fill the goal while it is in flight.
func (n *Node) tryDiscoveredRelay(peerID string) bool {
	n.mu.RLock()
	grow := len(n.peers) < n.discoveryNeighborGoal()
	n.mu.RUnlock()
	if !grow {
		return false
	}
	_, err := n.OpenRelaySessionAny(peerID, n.config.HandshakeTimeout())
	return err == nil
}

func (n *Node) discoveryBatchLimitLocked() int {
	if n.waitingRequested() {
		return 0
	}
	batch := n.config.GossipSub.DOut
	if batch <= 0 {
		batch = 2
	}
	return max(0, min(batch, n.config.MaxPeers-n.directPeerCountLocked()))
}

// A repair quota is a kind of neighbor discovery keeps a few direct
// sessions with whatever the neighbor goal. A deficit takes the best
// candidates of its kind ahead of ordinary growth, in the slots growth would
// use and past the goal when growth has none, and dials them despite the
// glare rule: such a peer may have met its own goal and never initiate. A
// missing kind never restarts plain growth.
type repairQuota struct {
	want int
	is   func(n *Node, peerID string, info knownPeer) bool
	// explore marks a kind known only once its advert arrives after a
	// handshake: with none known, the deficit probes (see probeLimit).
	explore bool
}

var (
	// anchorQuota keeps sessions with two anchors on a node that pins a
	// fast relay authority. The two ends of a call wait at different
	// relays, and a rendezvous opens reliably only at a relay the node
	// already holds a session with. Most of the shared network passes no
	// onion advert on, so a node whose first neighbors are all such peers
	// would otherwise never learn of a relay.
	anchorQuota = repairQuota{want: 2, is: func(n *Node, peerID string, _ knownPeer) bool { return n.isAnchor(peerID) }, explore: true}
	// relayQuota keeps relay-capable sessions alive for the relay fallback
	// path (and relay_ready); beyond it, relay-capable peers are dialed only
	// when no plain candidate is available.
	relayQuota = repairQuota{want: 2, is: func(_ *Node, _ string, info knownPeer) bool { return info.relayCapable }}
)

// repairQuotas lists the quotas this node keeps, in the order a pass
// serves them.
func (n *Node) repairQuotas() []repairQuota {
	if n.anchorsWanted() {
		return []repairQuota{anchorQuota, relayQuota}
	}
	return []repairQuota{relayQuota}
}

// heldLocked counts the direct sessions of quota's kind.
func (n *Node) heldLocked(quota repairQuota) int {
	count := 0
	for peerID, peer := range n.peers {
		if peer != nil && !peer.relayed && quota.is(n, peerID, n.knownPeers[peerID]) {
			count++
		}
	}
	return count
}

func (n *Node) repairDeficitLocked(quota repairQuota) int {
	return max(0, min(quota.want-n.heldLocked(quota), n.discoveryBatchLimitLocked()))
}

// repairingLocked lists the quotas short of sessions.
func (n *Node) repairingLocked() []repairQuota {
	var short []repairQuota
	for _, quota := range n.repairQuotas() {
		if n.repairDeficitLocked(quota) > 0 {
			short = append(short, quota)
		}
	}
	return short
}

// repairCandidate reports whether one of the short quotas may dial peerID:
// as one of its kind or, with no ordinary slot to spend, as the probe of an
// exploring quota.
func (n *Node) repairCandidate(short []repairQuota, peerID string, info knownPeer, ordinary int) bool {
	for _, quota := range short {
		if quota.is(n, peerID, info) || (quota.explore && ordinary == 0) {
			return true
		}
	}
	return false
}

// selectDiscoveryTargetsLocked picks a pass's dials: every quota's repairs
// and the exploration probe first, then ordinary growth in the slots they
// left. Every pick must fit the pass's dial spread (node_subnet_limit.go).
// Repairs that fill the batch leave the probe to a later pass.
func (n *Node) selectDiscoveryTargetsLocked(candidates []discoveredPeerTarget) []discoveredPeerTarget {
	now, batch := time.Now(), n.discoveryBatchLimitLocked()
	spread := n.dialSpreadLocked(now)
	fits := func(target discoveredPeerTarget) bool {
		return spread.take(target.addr, n.sparedLocked(target.peerID))
	}
	var picked, taken []discoveredPeerTarget
	for _, quota := range n.repairQuotas() {
		taken, candidates = n.takeRepairsLocked(quota, candidates, fits)
		picked = append(picked, taken...)
	}
	if len(picked) < batch {
		taken, candidates = n.takeProbeLocked(candidates, now, fits)
		picked = append(picked, taken...)
	}
	selected := slices.Concat(picked, selectDialTargets(candidates, n.discoveryDialBudgetLocked()-len(picked), fits))
	return selected[:min(len(selected), batch)]
}

// takeRepairsLocked takes up to quota's deficit of its kind that fit out of
// the ranked candidates, the best first. It returns them and the rest.
func (n *Node) takeRepairsLocked(quota repairQuota, candidates []discoveredPeerTarget, fits func(discoveredPeerTarget) bool) (picked, rest []discoveredPeerTarget) {
	deficit := n.repairDeficitLocked(quota)
	if deficit == 0 {
		return nil, candidates
	}
	rest = make([]discoveredPeerTarget, 0, len(candidates))
	for _, target := range candidates {
		if len(picked) < deficit && quota.is(n, target.peerID, target.info) && fits(target) {
			picked = append(picked, target)
		} else {
			rest = append(rest, target)
		}
	}
	return picked, rest
}

// An exploring quota with none of its kind to dial probes: at the neighbor
// goal, each dial pass dials one candidate this node never contacted, and
// once the probe's first advert had time to arrive closeSpentProbes closes
// it unless it is of an exploring kind or the node fell to its goal.
// Exploration therefore holds at most probeLimit sessions at once and
// contacts each peer once; it never keeps a probe as a neighbor past the
// goal.
const (
	probeLimit = 8
	// probeGrace outlasts the advert a peer sends right after the
	// handshake, and the window in which a closed session reads as a
	// refusal.
	probeGrace = 5 * time.Second
	// exploreSpacing spaces probes. The known-peer and seed passes of one
	// dial phase run within it, so the phase probes once; a tracker kick
	// may add one between phases.
	exploreSpacing = time.Second
	// contactedLimit bounds the peers and addresses remembered as
	// contacted; the oldest is forgotten first.
	contactedLimit = 1024
)

// exploringLocked reports whether this pass may dial a probe: the node is at
// its neighbor goal, an exploring quota is short and knows no peer of its
// kind discovery could dial now, no probe started within exploreSpacing,
// and fewer than probeLimit are open.
func (n *Node) exploringLocked(now time.Time) bool {
	if n.discoveryDialBudgetLocked() > 0 || now.Sub(n.probedAt) < exploreSpacing || n.openProbesLocked() >= probeLimit {
		return false
	}
	cooldown := n.discoveryDialCooldown()
	for _, quota := range n.repairQuotas() {
		if quota.explore && n.repairDeficitLocked(quota) > 0 && !n.knowsDialableLocked(quota, cooldown, now) {
			return true
		}
	}
	return false
}

func (n *Node) knowsDialableLocked(quota repairQuota, cooldown time.Duration, now time.Time) bool {
	for peerID, info := range n.knownPeers {
		if quota.is(n, peerID, info) && n.knownPeerDialableLocked(peerID, info, cooldown, now) {
			return true
		}
	}
	return false
}

func (n *Node) openProbesLocked() int {
	count := 0
	for _, peer := range n.peers {
		if peer != nil && peer.probe {
			count++
		}
	}
	return count
}

// takeProbeLocked takes the best candidate this node never contacted that
// fits as the pass's probe when it is exploring. It returns it and the rest.
func (n *Node) takeProbeLocked(candidates []discoveredPeerTarget, now time.Time, fits func(discoveredPeerTarget) bool) (probe, rest []discoveredPeerTarget) {
	if !n.exploringLocked(now) {
		return nil, candidates
	}
	for i, target := range candidates {
		if !n.contactedLocked(target.peerID) && !n.contactedLocked(target.addr) && fits(target) {
			n.probeLocked(now, target.peerID, target.addr)
			return []discoveredPeerTarget{target}, append(candidates[:i:i], candidates[i+1:]...)
		}
	}
	return nil, candidates
}

// addrDialLimitLocked is how many dials a tracker kick or seed pass may
// start: the ordinary budget or, when exploring, one probe that only an
// address this node never contacted may take.
func (n *Node) addrDialLimitLocked(now time.Time) (limit int, probing bool) {
	if budget := n.discoveryDialBudgetLocked(); budget > 0 || !n.exploringLocked(now) {
		return budget, false
	}
	return 1, true
}

// claimAddrDialLocked notes the dial a tracker kick or seed pass starts at
// addr, as the pass's probe when probe is set.
func (n *Node) claimAddrDialLocked(addr string, now time.Time, probe bool) {
	n.bootstrapDials[addr] = now
	n.hostDials[dialHost(addr)] = now
	if probe {
		n.probeLocked(now, addr)
	}
}

// probeLocked notes a probe dial to keys, its peer id and address as known.
func (n *Node) probeLocked(now time.Time, keys ...string) {
	n.probedAt = now
	for _, key := range keys {
		if key != "" {
			n.contacted.put(key, true)
		}
	}
}

func (n *Node) contactedLocked(key string) bool {
	_, seen := n.contacted.get(key)
	return seen
}

// noteContactLocked remembers a peer that now holds a session and the
// address it came over, and reports whether this node dialed it as a probe.
func (n *Node) noteContactLocked(peerID, addr string, outbound bool) (probe bool) {
	for _, key := range []string{peerID, addr} {
		if key == "" {
			continue
		}
		pending, _ := n.contacted.get(key)
		probe = probe || (outbound && pending)
		n.contacted.put(key, false)
	}
	return probe
}

// closeSpentProbes closes the probes past their grace that are of no
// exploring quota's kind while the node is above its neighbor goal; a probe
// that is one, or that the goal needs, stays as a neighbor.
func (n *Node) closeSpentProbes(now time.Time) {
	n.mu.Lock()
	var spent []*peerConn
	for peerID, peer := range n.peers {
		if peer == nil || !peer.probe || now.Sub(peer.connectedAt) < probeGrace {
			continue
		}
		if n.exploredKindLocked(peerID) || len(n.peers)-len(spent) <= n.discoveryNeighborGoal() {
			peer.probe = false
			continue
		}
		spent = append(spent, peer)
	}
	n.mu.Unlock()
	for _, peer := range spent {
		peer.closeSession()
	}
}

func (n *Node) exploredKindLocked(peerID string) bool {
	for _, quota := range n.repairQuotas() {
		if quota.explore && quota.is(n, peerID, n.knownPeers[peerID]) {
			return true
		}
	}
	return false
}
