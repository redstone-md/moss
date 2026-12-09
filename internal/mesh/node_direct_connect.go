package mesh

import (
	"context"
	"net"
	"net/netip"
	"time"

	"github.com/redstone-md/moss/internal/nat"
)

func (n *Node) directPeerConnected(peerID string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	peer := n.peers[peerID]
	return peer != nil && !peer.relayed
}

func (n *Node) currentPeerCount() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.peers)
}

func (n *Node) establishedRelaySession(targetPeerID string) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, session := range n.relayLocals {
		if session.remotePeerID == targetPeerID && session.established {
			return session.sessionID
		}
	}
	return ""
}

// tryDirectConnect reaches a peer directly, honouring the relay preference: a
// pair that is hard on both ends should land on a relay quickly rather than sit
// out a punch that is unlikely to complete. Someone is waiting on this path.
func (n *Node) tryDirectConnect(targetPeerID string, timeout time.Duration) bool {
	return n.tryDirect(targetPeerID, timeout, false)
}

// tryDirectUpgrade punches regardless of the relay preference.
//
// It runs against a peer we ALREADY reach through a relay, so nobody is waiting
// and there is nothing to lose by trying: success trades a volunteer's bandwidth
// and an extra hop for a direct path, which is the entire point of the mesh.
// moss also carries port prediction, built precisely for the symmetric NAT this
// preference gives up on.
//
// Without this split, the preference reached the upgrade path too — so a
// symmetric pair, once relayed, was never tried again and relay stopped being a
// fallback and became a terminus.
//
// An upgrade dials only into a subnet with room (node_subnet_limit.go): the
// address the pass picked by may have moved since.
func (n *Node) tryDirectUpgrade(targetPeerID string, timeout time.Duration) bool {
	if !n.subnetRoom(targetPeerID) {
		return n.directPeerConnected(targetPeerID)
	}
	return n.tryDirect(targetPeerID, timeout, true)
}

func (n *Node) tryDirect(targetPeerID string, timeout time.Duration, force bool) bool {
	return n.tryDirectContext(context.Background(), targetPeerID, timeout, force)
}

func (n *Node) tryDirectContext(ctx context.Context, targetPeerID string, timeout time.Duration, force bool) bool {
	if n.restrained() {
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	deadline := time.Now().Add(timeout)
	n.mu.RLock()
	targetInfo, ok := n.knownPeers[targetPeerID]
	n.mu.RUnlock()
	if remaining := time.Until(deadline); remaining > 0 {
		refreshBudget := initialDirectRefreshBudget(remaining)
		if refreshBudget > 0 {
			n.refreshExternalAddress(time.Now().Add(refreshBudget))
			if n.waitForDirectPeerContext(ctx, targetPeerID, minDuration(100*time.Millisecond, time.Until(deadline))) {
				return true
			}
		}
	}
	if ok && targetInfo.addr != "" {
		dialBudget := initialDirectDialBudget(targetInfo, time.Until(deadline))
		if dialBudget > 0 {
			dialCtx, cancel := context.WithTimeout(ctx, dialBudget)
			n.connectPeerWithHint(dialCtx, targetInfo.addr, targetPeerID)
			cancel()
			if n.waitForDirectPeerContext(ctx, targetPeerID, minDuration(250*time.Millisecond, time.Until(deadline))) {
				return true
			}
		}
	}
	if ctx.Err() != nil || time.Until(deadline) <= 0 {
		return n.directPeerConnected(targetPeerID)
	}
	if !ok || targetInfo.addr == "" {
		// Upgrade target with no observable address: a relayed peer registered
		// with no addr (registerRelayedPeerLocked keeps info.addr empty) has
		// nothing to dial and nothing to punch — and a nobody-waiting upgrade
		// has no reason to sleep out its whole budget waiting for a peer that
		// will not dial us either. On a CI runner with no answers to the
		// binding observation this branch was a full-budget park repeated by
		// every promotion tick. Fail fast; the maintenance pass re-arms as
		// soon as an announcement or a punch reply names an address.
		if force {
			return n.directPeerConnected(targetPeerID)
		}
		return n.waitForDirectPeerContext(ctx, targetPeerID, time.Until(deadline))
	}
	if !force && n.shouldPreferRelayForTarget(targetPeerID) {
		return n.waitForDirectPeerContext(ctx, targetPeerID, time.Until(deadline))
	}
	if n.attemptHolePunchContext(ctx, targetPeerID, time.Until(deadline), force) {
		return true
	}
	finalBudget := finalDirectDialBudget(targetInfo, time.Until(deadline))
	if finalBudget > 0 {
		dialCtx, cancel := context.WithTimeout(ctx, finalBudget)
		n.connectPeerWithHint(dialCtx, targetInfo.addr, targetPeerID)
		cancel()
		if n.waitForDirectPeerContext(ctx, targetPeerID, minDuration(250*time.Millisecond, time.Until(deadline))) {
			return true
		}
	}
	return n.waitForDirectPeerContext(ctx, targetPeerID, time.Until(deadline))
}

func initialDirectRefreshBudget(total time.Duration) time.Duration {
	if total <= 0 {
		return 0
	}
	budget := total / 3
	if budget > time.Second {
		budget = time.Second
	}
	if budget < 250*time.Millisecond {
		return total
	}
	return budget
}

func initialDirectDialBudget(targetInfo knownPeer, total time.Duration) time.Duration {
	if total <= 0 {
		return 0
	}
	if shouldUseShortDirectProbe(targetInfo) {
		budget := total / 4
		if budget > 750*time.Millisecond {
			budget = 750 * time.Millisecond
		}
		if budget < 250*time.Millisecond {
			budget = minDuration(total, 250*time.Millisecond)
		}
		return budget
	}
	return total
}

func finalDirectDialBudget(targetInfo knownPeer, total time.Duration) time.Duration {
	if total <= 0 {
		return 0
	}
	if shouldUseShortDirectProbe(targetInfo) {
		return minDuration(total, time.Second)
	}
	return total
}

func shouldUseShortDirectProbe(targetInfo knownPeer) bool {
	if targetInfo.addr == "" {
		return false
	}
	host, _, err := net.SplitHostPort(targetInfo.addr)
	if err == nil {
		if ip, err := netip.ParseAddr(host); err == nil {
			ip = ip.Unmap()
			if ip.IsLoopback() || ip.IsPrivate() {
				return false
			}
		}
	}
	if targetInfo.lan || targetInfo.publicReachable {
		return false
	}
	switch targetInfo.natType {
	case nat.TypePublic:
		return false
	default:
		return true
	}
}

func preferredKnownPeerAddr(current knownPeer, candidate string) string {
	if candidate == "" {
		return current.addr
	}
	if current.addr == "" {
		return candidate
	}
	currentRank := knownPeerAddrRank(current.addr)
	candidateRank := knownPeerAddrRank(candidate)
	if candidateRank > currentRank {
		return candidate
	}
	if candidateRank < currentRank {
		return current.addr
	}
	return candidate
}

func shouldFreezeDirectKnownPeerAddr(current knownPeer, candidate, liveSessionAddr string) bool {
	if (!current.direct && !current.verified) || current.addr == "" {
		return false
	}
	currentRank := knownPeerAddrRank(current.addr)
	candidateRank := knownPeerAddrRank(candidate)
	if candidateRank < currentRank {
		return true
	}
	selfAnnounced := liveSessionAddr != ""
	if !selfAnnounced {
		return true
	}
	if currentRank < 3 || candidateRank < 3 {
		return current.addr == liveSessionAddr || liveSessionAddr == ""
	}
	return false
}

func knownPeerAddrRank(addr string) int {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return 0
	}
	ip = ip.Unmap()
	switch {
	case ip.IsGlobalUnicast() && !ip.IsPrivate() && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() && !isCarrierGradeAddr(ip):
		return 3
	case isCarrierGradeAddr(ip):
		return 2
	case ip.IsPrivate():
		return 1
	default:
		return 0
	}
}
