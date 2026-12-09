package mesh

import "slices"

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

func (n *Node) discoveryRelayBudgetLocked() int {
	return max(0, min(relayDialQuota-n.relayCapableConnectedLocked(), n.discoveryBatchLimitLocked()))
}

// selectDiscoveryTargetsLocked picks a pass's dials: anchor repairs first,
// filling ordinary slots, then relay repairs and ordinary growth.
func (n *Node) selectDiscoveryTargetsLocked(candidates []discoveredPeerTarget) []discoveredPeerTarget {
	anchors, candidates := n.selectAnchorTargetsLocked(candidates)
	ordinary, relay := n.discoveryDialBudgetLocked(), n.discoveryRelayBudgetLocked()
	ordinary = max(0, ordinary-len(anchors))
	selected := selectDialTargets(candidates, max(ordinary, relay), relay)
	// selectDialTargets reserves capable peers first. Extra repair slots may
	// only contain those peers: a missing relay must not restart plain growth.
	repairs := 0
	for _, target := range selected {
		if target.info.relayCapable && repairs < relay {
			repairs++
		}
	}
	selected = slices.Concat(anchors, selected[:min(len(selected), max(ordinary, repairs))])
	return selected[:min(len(selected), n.discoveryBatchLimitLocked())]
}
