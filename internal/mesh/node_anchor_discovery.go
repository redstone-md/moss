package mesh

import "time"

// An anchor is a peer whose advert in this node's onion directory is a
// consenting relay the pinned fast relay authority currently certifies.
// Anchors are recognised by that certificate, never by a pinned address: a
// connected peer sends its own advert first, so an anchor is known right
// after the handshake.
//
// A node that pins an authority keeps sessions with anchorQuota of them.
// The two ends of a call wait at different relays, and a rendezvous opens
// reliably only at a relay the node already holds a session with. Most of
// the shared network does not pass onion adverts on, so a node whose first
// neighbours are all such peers would otherwise never learn of a relay.
// Discovery repairs the deficit on top of the ordinary neighbour goal:
// first with the anchors the directory knows an address for, else with one
// candidate per dial pass the node has never held a session with.
const anchorQuota = 2

// anchorExploreHeadroom bounds exploration to this many sessions past the
// neighbour goal, so a node whose anchors are unreachable stops growing
// there. Sessions past it are kept; exploration resumes below it.
const anchorExploreHeadroom = 8

// anchorExploreSpacing spaces exploration dials. The known-peer and seed
// passes of one dial phase run within it, so the phase explores once; a
// tracker kick may add one between phases.
const anchorExploreSpacing = time.Second

// anchorExploredLimit bounds the peers and addresses remembered as held
// once; the oldest is forgotten first.
const anchorExploredLimit = 1024

// anchor reports whether the advert is a consenting relay the pinned
// authority certifies right now.
func (a onionAdvert) anchor() bool {
	return a.Relay && time.Now().Before(a.fastUntil)
}

// anchorsWanted reports whether this node keeps anchor sessions at all.
func (n *Node) anchorsWanted() bool {
	return n.onion != nil && n.onion.fastAuthority != nil
}

func (n *Node) isAnchor(peerID string) bool {
	advert, ok := n.onion.directory.advert(peerID)
	return ok && advert.anchor()
}

// anchorPeersLocked counts the direct sessions with anchors.
func (n *Node) anchorPeersLocked() int {
	if !n.anchorsWanted() {
		return 0
	}
	count := 0
	for peerID, peer := range n.peers {
		if peer != nil && !peer.relayed && n.isAnchor(peerID) {
			count++
		}
	}
	return count
}

// discoveryAnchorBudgetLocked is how many anchors this pass may still dial.
func (n *Node) discoveryAnchorBudgetLocked() int {
	if !n.anchorsWanted() {
		return 0
	}
	return max(0, min(anchorQuota-n.anchorPeersLocked(), n.discoveryBatchLimitLocked()))
}

// noteSessionForAnchorsLocked remembers a peer and the address it came
// over once it holds a session, so exploration never picks either again.
func (n *Node) noteSessionForAnchorsLocked(peerID, addr string) {
	if !n.anchorsWanted() {
		return
	}
	for _, key := range []string{peerID, addr} {
		if _, seen := n.anchorExplored.get(key); !seen && key != "" {
			n.anchorExplored.put(key, struct{}{})
		}
	}
}

func (n *Node) anchorExploredLocked(key string) bool {
	_, seen := n.anchorExplored.get(key)
	return seen
}

// anchorExplorationOpenLocked reports whether an exploration dial may
// start now: none started within anchorExploreSpacing, and the node is
// under its exploration headroom.
func (n *Node) anchorExplorationOpenLocked(now time.Time) bool {
	return now.Sub(n.anchorExploredAt) >= anchorExploreSpacing && len(n.peers) < n.discoveryNeighborGoal()+anchorExploreHeadroom
}

// takeAnchorExplorationLocked spends the exploration dial of this pass and
// reports whether one was left.
func (n *Node) takeAnchorExplorationLocked(now time.Time) bool {
	if !n.anchorExplorationOpenLocked(now) {
		return false
	}
	n.anchorExploredAt = now
	return true
}

// selectAnchorTargetsLocked takes an anchor deficit's dials out of the
// ranked candidates: the known anchors up to the deficit, or else the best
// candidate never held before. It returns them and the candidates left.
func (n *Node) selectAnchorTargetsLocked(candidates []discoveredPeerTarget) (picked, rest []discoveredPeerTarget) {
	budget := n.discoveryAnchorBudgetLocked()
	if budget == 0 {
		return nil, candidates
	}
	rest = make([]discoveredPeerTarget, 0, len(candidates))
	for _, target := range candidates {
		if len(picked) < budget && n.isAnchor(target.peerID) {
			picked = append(picked, target)
		} else {
			rest = append(rest, target)
		}
	}
	if len(picked) > 0 {
		return picked, rest
	}
	for i, target := range rest {
		if n.anchorExploredLocked(target.peerID) {
			continue
		}
		if !n.takeAnchorExplorationLocked(time.Now()) {
			break
		}
		return []discoveredPeerTarget{target}, append(rest[:i:i], rest[i+1:]...)
	}
	return nil, rest
}

// exploreAddrsLocked reports whether an address pass, which knows no peer
// ids, may add an exploration dial beyond its ordinary slots: the anchor
// deficit stands, the directory names no anchor the known-peer pass could
// dial now, the pass has a free slot and exploration is open. The pass
// spends it with takeAnchorExplorationLocked on an address
// anchorExploredLocked does not hold.
func (n *Node) exploreAddrsLocked(ordinary int, now time.Time) bool {
	if !n.anchorExplorationOpenLocked(now) || ordinary >= n.discoveryBatchLimitLocked() || n.discoveryAnchorBudgetLocked() == 0 {
		return false
	}
	cooldown := n.discoveryDialCooldown()
	for peerID, info := range n.knownPeers {
		if n.isAnchor(peerID) && n.knownPeerDialableLocked(peerID, info, cooldown, now) {
			return false
		}
	}
	return true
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
		if !taken[dialHost(addr)] && !n.anchorExploredLocked(addr) {
			n.takeAnchorExplorationLocked(now)
			return addr
		}
	}
	return ""
}
