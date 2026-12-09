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

// A repair quota is a kind of neighbour discovery keeps a few direct
// sessions with whatever the neighbour goal. A deficit takes the best
// candidates of its kind ahead of ordinary growth, in the slots growth would
// use and past the goal when growth has none, and dials them despite the
// glare rule: such a peer may have met its own goal and never initiate. A
// missing kind never restarts plain growth.
type repairQuota struct {
	want int
	is   func(n *Node, peerID string, info knownPeer) bool
	// explore marks a kind known only once its advert arrives after a
	// handshake: with none known, the deficit dials one candidate per pass
	// that this node never held a session with.
	explore bool
}

var (
	// anchorQuota keeps sessions with two anchors on a node that pins a
	// fast relay authority. The two ends of a call wait at different
	// relays, and a rendezvous opens reliably only at a relay the node
	// already holds a session with. Most of the shared network passes no
	// onion advert on, so a node whose first neighbours are all such peers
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

// repairs reports whether one of the quotas short of sessions may dial
// peerID: as one of its kind or, with no ordinary slot to spend, as a
// candidate an exploring quota may try.
func (n *Node) repairs(short []repairQuota, peerID string, info knownPeer, ordinary int) bool {
	for _, quota := range short {
		if quota.is(n, peerID, info) || (quota.explore && ordinary == 0) {
			return true
		}
	}
	return false
}

// selectDiscoveryTargetsLocked picks a pass's dials: every quota's repairs
// first, then ordinary growth in the slots they left.
func (n *Node) selectDiscoveryTargetsLocked(candidates []discoveredPeerTarget) []discoveredPeerTarget {
	var repairs []discoveredPeerTarget
	for _, quota := range n.repairQuotas() {
		var picked []discoveredPeerTarget
		picked, candidates = n.takeRepairsLocked(quota, candidates)
		repairs = append(repairs, picked...)
	}
	selected := slices.Concat(repairs, selectDialTargets(candidates, n.discoveryDialBudgetLocked()-len(repairs)))
	return selected[:min(len(selected), n.discoveryBatchLimitLocked())]
}

// takeRepairsLocked takes quota's deficit out of the ranked candidates: the
// best of its kind or, for an exploring quota with none of its kind among
// them, the best candidate never held. It returns them and the rest.
func (n *Node) takeRepairsLocked(quota repairQuota, candidates []discoveredPeerTarget) (picked, rest []discoveredPeerTarget) {
	deficit := n.repairDeficitLocked(quota)
	if deficit == 0 {
		return nil, candidates
	}
	rest = make([]discoveredPeerTarget, 0, len(candidates))
	for _, target := range candidates {
		if len(picked) < deficit && quota.is(n, target.peerID, target.info) {
			picked = append(picked, target)
		} else {
			rest = append(rest, target)
		}
	}
	if len(picked) > 0 || !quota.explore {
		return picked, rest
	}
	for i, target := range rest {
		if n.exploredLocked(target.peerID) {
			continue
		}
		if !n.takeExplorationLocked(time.Now()) {
			break
		}
		return []discoveredPeerTarget{target}, append(rest[:i:i], rest[i+1:]...)
	}
	return nil, rest
}

// exploreHeadroom bounds exploration to this many sessions past the
// neighbour goal, so a node whose quota is out of reach stops growing
// there. Sessions past it are kept; exploration resumes below it.
const exploreHeadroom = 8

// exploreSpacing spaces exploration dials. The known-peer and seed passes
// of one dial phase run within it, so the phase explores once; a tracker
// kick may add one between phases.
const exploreSpacing = time.Second

// exploredLimit bounds the peers and addresses remembered as held once; the
// oldest is forgotten first.
const exploredLimit = 1024

// noteExploredLocked remembers a peer and the address it came over once it
// holds a session, so exploration never picks either again.
func (n *Node) noteExploredLocked(peerID, addr string) {
	for _, key := range []string{peerID, addr} {
		if key != "" && !n.exploredLocked(key) {
			n.explored.put(key, struct{}{})
		}
	}
}

func (n *Node) exploredLocked(key string) bool {
	_, seen := n.explored.get(key)
	return seen
}

// explorationOpenLocked reports whether an exploration dial may start now:
// none started within exploreSpacing, and the node is under its headroom.
func (n *Node) explorationOpenLocked(now time.Time) bool {
	return now.Sub(n.exploredAt) >= exploreSpacing && len(n.peers) < n.discoveryNeighborGoal()+exploreHeadroom
}

// takeExplorationLocked spends the exploration dial of this pass and
// reports whether one was left.
func (n *Node) takeExplorationLocked(now time.Time) bool {
	if !n.explorationOpenLocked(now) {
		return false
	}
	n.exploredAt = now
	return true
}

// exploreAddrsLocked reports whether an address pass, which knows no peer
// ids, may add an exploration dial beyond its ordinary slots: an exploring
// quota is short and knows no peer of its kind the known-peer pass could
// dial now, the pass has a free slot and exploration is open. The pass
// spends it with takeExplorationLocked on an address exploredLocked does
// not hold.
func (n *Node) exploreAddrsLocked(ordinary int, now time.Time) bool {
	if !n.explorationOpenLocked(now) || ordinary >= n.discoveryBatchLimitLocked() {
		return false
	}
	cooldown := n.discoveryDialCooldown()
	for _, quota := range n.repairingLocked() {
		if quota.explore && !n.knowsDialableLocked(quota, cooldown, now) {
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

// exploreSeedLocked spends the exploration dial of a seed pass on the first
// of the sorted spare seeds this node never held, on a host selected does
// not already take, and returns it; "" when none qualifies.
func (n *Node) exploreSeedLocked(spare, selected []string, now time.Time) string {
	taken := make(map[string]bool, len(selected))
	for _, addr := range selected {
		taken[dialHost(addr)] = true
	}
	for _, addr := range spare {
		if !taken[dialHost(addr)] && !n.exploredLocked(addr) {
			n.takeExplorationLocked(now)
			return addr
		}
	}
	return ""
}
