package mesh

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/transport"
)

// supernodeReannounceEveryTicks throttles how often an active SuperNode
// re-broadcasts its signed SupernodeAnnounce (every N maintenance heartbeats), so
// peers that joined after promotion converge on its relay role without flooding
// the mesh. At the default 1s heartbeat this is ~10s; tests using a faster
// heartbeat converge proportionally sooner.
const supernodeReannounceEveryTicks uint64 = 10

func (n *Node) removePeer(peerID string, session *transport.Session) {
	n.removePeerForPolicy(peerID, session, nil)
}

// Retire a captured waiting path only while its policy generation still owns it.
// Logical removal happens under the same lock as SetActivityMode; closing the
// retired transport and the remaining cleanup need no policy lock.
func (n *Node) removePeerForPolicy(peerID string, session *transport.Session, waitingAttempt *uint64) bool {
	return n.removePeerWithPolicy(peerID, session, waitingAttempt, false)
}

func (n *Node) removePeerWithPolicy(peerID string, session *transport.Session, waitingAttempt *uint64, unusedCandidate bool) bool {
	n.mu.Lock()
	peer := n.peers[peerID]
	if peer == nil || peer.session != session {
		n.mu.Unlock()
		return false
	}
	if waitingAttempt != nil && (!n.started || !n.waitingRequested() || n.activity.attempt != *waitingAttempt || (peerID == n.activity.attachment && !unusedCandidate) || peerID == n.activity.candidate) {
		n.mu.Unlock()
		return false
	}
	if unusedCandidate && (n.waitingCandidateCarriesApplicationLocked(peer) || (peerID == n.activity.attachment && n.activity.reachability == "ready") || (peer == n.activity.rendezvous && n.waitingCarrierAuthenticatedLocked(peer))) {
		n.mu.Unlock()
		return false
	}
	if n.restoreCarrierReplacementLocked(peer) {
		n.mu.Unlock()
		return true
	}
	if unusedCandidate && peerID == n.activity.attachment {
		n.activity.attachment = ""
	}
	// Capture before the entry goes: how long the session held, and whether it
	// died on missed pings, is what tells a NAT mapping timing out apart from an
	// ordinary disconnect. Sessions dropping at a flat interval is a signature,
	// and it should be a query rather than something to reconstruct from logs.
	endedRelayed, endedAt, endedMisses, endedOrigin := peer.relayed, peer.connectedAt, peer.pingMisses, peer.origin
	endedInbound := peer.inboundPackets.Load()
	if !peer.relayed {
		if target := n.explicitTargets[peerID]; target != nil {
			if endedInbound > 0 {
				target.recoveryVia = ""
			}
			if n.activity.optedIn {
				target.identityRetry = true
			} else if endedInbound > 0 {
				target.identityRetry = false
			}
		}
	}
	// A non-nil session can still have no remote: a relayed peer carries none at
	// all, and a session whose carrier is already gone returns nil here. Reading
	// through that panicked a test outright — in production it would have taken
	// the node down on an ordinary disconnect, which is a poor trade for a
	// telemetry field.
	endedTransport := ""
	waitingAttachmentLost := n.waitingRequested() && (peerID == n.activity.attachment || n.activity.rendezvous == peer)
	if n.activity.rendezvous == peer {
		n.activity.rendezvous = nil
	}
	if waitingAttachmentLost {
		n.activity.lastCandidate = n.knownPeers[peerID].addr
		if n.activity.lastCandidate == "" {
			n.activity.lastCandidate = peer.addr
		}
	}
	if peer.session != nil {
		if remote := peer.session.RemoteAddr(); remote != nil {
			endedTransport = remote.Network()
		}
	}
	n.emitSessionClose(peerID, time.Since(endedAt), endedMisses, endedOrigin, endedInbound, endedRelayed)
	delete(n.peers, peerID)
	delete(n.suppress, peerID)
	delete(n.relayBuckets, peerID)
	delete(n.relayConsumers, peerID)
	delete(n.directProbes, peerID)
	// A session that died on missed pings is a FAILED path, whatever the dial
	// thought.
	//
	// Clearing the cooldown here means an instant redial, which is right for a
	// peer that simply went away. It is wrong for one that answers the dial and
	// then never speaks: the connect succeeds, so the backoff records success and
	// resets, the session dies at six misses ~37s later, and it redials at once —
	// forever, with no backoff ever engaging. That loop is what players feel as
	// entering a lobby on the fourth or fifth try.
	//
	// A peer drowning in its own flood cannot be fixed from here, and there
	// is no need to keep proving it every 37s: the ping-death charge below is
	// that space-out, and any healthy session clears it again.
	//
	// An instant, silent death is a refusal at the far door, not churn: the
	// dial reported success the moment registration completed, the far side
	// closed the session before a single packet crossed — a full peer, or the
	// far end's own duplicate choice. That success reset the cooldown, and
	// the census watched the same live hosts get a fresh handshake every
	// ~3 seconds for a whole 150s run (~150 "duplicate connection" closes
	// against a handful of masq hosts). Charge it exactly like the
	// ping-death path so every dialler — discovered targets, kick, seeds —
	// spaces out, and the host charge keeps the kick and seed passes off
	// that machine too. A session that survives clears it on its next
	// success. The signature is safe to charge: a replacement closes the
	// OLD session after the directory already points at the new one, so this
	// guard never runs for it, and a confirmed datagram session always has
	// inbound packets.
	instantRefusal := !endedRelayed && endedInbound == 0 && time.Since(endedAt) < peerInstantRefusalWindow
	if endedMisses >= peerDisconnectMissLimit {
		n.peerDialFailures[peerID]++
		n.peerDials[peerID] = time.Now()
	} else if instantRefusal {
		n.peerDialFailures[peerID]++
		n.peerDials[peerID] = time.Now()
	} else {
		delete(n.peerDials, peerID)
		delete(n.peerDialFailures, peerID)
	}
	refusalAddr := ""
	if instantRefusal {
		refusalAddr = peer.addr
	}
	removedRelayed := make([]string, 0)
	var fallback *peerConn
	for sessionID, relaySession := range n.relayLocals {
		if relaySession.viaPeerID == peerID || relaySession.remotePeerID == peerID {
			// Only the original live waiter may reuse this signed Request after
			// an authenticated replacement. Established dependencies still retire.
			if relaySession.viaPeerID == peerID && !relaySession.established && relaySession.pending != nil && relaySession.pending.context.Err() == nil && n.started {
				continue
			}
			if n.waitingRequested() && relaySession.viaPeerID == peerID {
				n.retainWaitingApplicationPathLocked(relaySession)
			}
			// The old direct path may close before the carrier's accept arrives.
			// Keep that bounded in-flight migration owned by its original waiter.
			if n.waitingRequested() && relaySession.remotePeerID == peerID && !relaySession.established {
				if via := n.peers[relaySession.viaPeerID]; via != nil && !via.relayed {
					continue
				}
			}
			if relaySession.remotePeerID == peerID && relaySession.viaPeerID != peerID && relaySession.established {
				if via := n.peers[relaySession.viaPeerID]; via != nil && !via.relayed {
					if replacement, refused := n.registerRelayedPeerLocked(relaySession); !refused && replacement != nil {
						replacement.applicationUsed.Store(peer.applicationUsed.Load())
						fallback = replacement
						continue
					}
				}
			}
			if n.removeRelayedPeerLocked(relaySession) {
				removedRelayed = append(removedRelayed, relaySession.remotePeerID)
			}
			n.retireRelayLocalLocked(sessionID)
			delete(n.directProbes, relaySession.remotePeerID)
		}
	}
	for sessionID, route := range n.relayRoutes {
		if route.initiator != peerID && route.target != peerID {
			continue
		}
		n.retireRelayRouteLocked(sessionID, time.Now())
	}
	if info, ok := n.knownPeers[peerID]; ok {
		info.direct = false
		info.lastSeen = time.Now()
		n.knownPeers[peerID] = info
	}
	n.cleanupDepartedPeersLocked(append(removedRelayed, peerID))
	n.mu.Unlock()
	if state := peer.replacement.Load(); state != nil && !state.committed.Load() && !state.restored.Load() {
		state.old.closeSession()
	}
	if waitingAttachmentLost {
		n.wakeActivity()
	}
	// The refusal's host charge: under NO n.mu (noteHostDialOutcome takes the
	// node lock itself). The kick and seed passes skip a host in backoff, so
	// a machine that keeps slamming the door stops costing them slots.
	if refusalAddr != "" {
		n.noteHostDialOutcome(refusalAddr, false)
	}
	n.recalculateIPColocationPenalties()
	if fallback != nil {
		n.activateRelayedPeer(fallback)
	} else if peer != nil {
		n.enqueueEvent(EventPeerLeft, map[string]string{"peer": peerID, "addr": peer.addr})
		n.reportSessionLifetime(endedRelayed, endedAt, endedMisses, endedOrigin, endedTransport, endedInbound, peerID)
	}
	return true
}

// Caller holds n.mu. Retirement and peer-keyed cleanup must be one admission
// boundary: a fresh relay/GRAFT may otherwise be erased by an old direct tail.
// Queue closure never waits for a worker and preserves n.mu → outboundMu order.
func (n *Node) cleanupDepartedPeersLocked(ids []string) {
	for _, id := range ids {
		if n.peers[id] != nil {
			continue
		}
		n.teardownOutboundQueue(id)
		n.pubsub.RemovePeer(id)
		n.scoring.Remove(id)
	}
}

func (n *Node) observeMeshDelivery(channel, messageID, peerID string) {
	if channel == "" || messageID == "" || peerID == "" {
		return
	}
	if !n.pubsub.InMesh(channel, peerID) {
		return
	}
	if n.isPeerBelowBaseline(peerID) {
		return
	}
	expected := make(map[string]struct{})
	for _, meshPeerID := range n.pubsub.MeshPeers(channel) {
		if n.isPeerBelowBaseline(meshPeerID) {
			continue
		}
		expected[meshPeerID] = struct{}{}
	}
	due := time.Now().Add(n.config.Heartbeat())
	if n.config.Heartbeat() <= 0 {
		due = time.Now().Add(time.Second)
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	obs := n.meshDeliveries[messageID]
	if obs == nil {
		obs = &meshDeliveryObservation{
			due:       due,
			expected:  expected,
			delivered: make(map[string]struct{}),
		}
		n.meshDeliveries[messageID] = obs
	}
	if _, ok := obs.expected[peerID]; ok {
		obs.delivered[peerID] = struct{}{}
	}
}

func (n *Node) evaluateMeshDeliveryDeficits(now time.Time) {
	n.mu.Lock()
	expired := make([]*meshDeliveryObservation, 0, len(n.meshDeliveries))
	for messageID, obs := range n.meshDeliveries {
		if now.Before(obs.due) {
			continue
		}
		expired = append(expired, obs)
		delete(n.meshDeliveries, messageID)
	}
	n.mu.Unlock()

	for _, obs := range expired {
		for peerID := range obs.expected {
			if _, delivered := obs.delivered[peerID]; delivered {
				continue
			}
			n.scoring.PenalizeMeshDelivery(peerID)
		}
	}
}

// handlePong records the round-trip of the answered probe and re-bases the
// probe floor at the pong's arrival: pingSentAt is set to now and, unlike
// pingPending, deliberately NOT zeroed. A non-zero timestamp is the base the
// probe floor (peerProbeInterval) counts from, so a healthy peer is re-pinged
// a full interval after its last pong, not on the very next conn-tick.
// Zeroing it here used to wipe that base on every pong, making
// peerProbeIntervalFloor dead code and pinging every connected peer once per
// ~1s maintenance pass — almost all idle-session traffic on a healthy mesh.
// The prune scan gates on pingPending, not on the zero value, so the retained
// timestamp cannot manufacture an expired-ping miss.
func (n *Node) handlePong(peer *peerConn, env gossip.Envelope) {
	if peer == nil || env.RequestID == "" {
		return
	}
	if n.confirmCarrierReplacement(peer, env.RequestID) {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	current := n.peers[peer.id]
	if current == nil || current.pingPending != env.RequestID || current.pingSentAt.IsZero() {
		return
	}
	now := time.Now()
	rtt := now.Sub(current.pingSentAt)
	if rtt <= 0 {
		rtt = time.Nanosecond
	}
	current.lastRTT = rtt
	current.pingPending = ""
	current.pingSentAt = now
	current.pingMisses = 0
}

// pingTarget pairs a peer selected for a latency probe with the request ID
// already written to its pingPending, so the unlocked send phase can clear the
// field if the write fails and the next pass re-probes instead of timing out.
type pingTarget struct {
	peer      *peerConn
	requestID string
}

// collectPingTargetsLocked marks probe-eligible peers with a fresh ping and
// returns the send list. Caller must hold n.mu. A peer holding an expired ping
// is deliberately left alone — consuming it belongs to the prune scan
// (collectPruneLocked), so a standalone probe never eats the timeout
// accounting the prune pass acts on.
func (n *Node) collectPingTargetsLocked(now time.Time) []pingTarget {
	interval := n.peerProbeInterval()
	targets := make([]pingTarget, 0, len(n.peers))
	for _, peer := range n.peers {
		if n.waitingRequested() && peer.relayed {
			continue
		}
		if peer.pingPending != "" {
			continue
		}
		if !peer.pingSentAt.IsZero() && now.Sub(peer.pingSentAt) < interval {
			continue
		}
		requestID, err := newRelaySessionID()
		if err != nil {
			continue
		}
		peer.pingPending = requestID
		peer.pingSentAt = now
		targets = append(targets, pingTarget{peer: peer, requestID: requestID})
	}
	return targets
}

// pingSendWorkers bounds the goroutines (and in-flight probe writes) one
// maintenance pass may use. Probe writes serialize per session on the
// session's write mutex, so workers contend only on the target channel; the
// bound exists so a pass over a large mesh cannot fan out one goroutine per
// peer. Stalled sessions, not the worker count, are the limiting factor: a
// stalled WritePacket holds its worker for the full stream write timeout,
// and 16 simultaneous stalled writes is far past a mesh that is still
// making progress.
const pingSendWorkers = 16

// sendPingTargets writes the queued pings. On a running node the writes go to
// a bounded worker pool so the maintenance loop is never the thing a stalled
// peer blocks: every WritePacket on a stream session can stall for the full
// stream write timeout on the session's write mutex, and the old serial loop
// chained those stalls — one stalled peer delayed every peer after it in the
// pass, while all their pings had already been timestamped at collect time,
// so the prune scan read the accumulated delay as expiry and healthy peers
// collected one phantom miss per pass until the six-miss limit disconnected
// them. With per-target workers the stalled peer stalls only itself; a write
// that fails outright still clears the peer's pending ping (clearFailedPings)
// so the next pass re-probes instead of aging into a miss. On a node that
// never started — unit tests drive the probe functions directly — or one
// that is stopping, the writes stay synchronous so the observable behavior
// of an unstarted node is unchanged.
func (n *Node) sendPingTargets(targets []pingTarget) {
	if len(targets) == 0 {
		return
	}
	// One RLock section covers the started-check AND the worker spawn: Stop
	// flips `started` and swaps the peer table under the WRITE lock before it
	// cancels and waits, so a worker registered here is n.wg-counted before
	// wg.Wait can run — wg.Add can never race Stop's Wait — and a node that
	// already stopped takes the synchronous path instead. The same contract
	// sendOrEnqueueWire documents.
	n.mu.RLock()
	ctx, started := n.rootCtx, n.started
	if !started || ctx == nil || ctx.Err() != nil {
		n.mu.RUnlock()
		n.sendPingTargetsSync(targets)
		return
	}
	workers := min(len(targets), pingSendWorkers)
	queue := make(chan pingTarget, len(targets))
	for _, target := range targets {
		queue <- target
	}
	close(queue)
	for range workers {
		n.wg.Add(1)
		go n.pingSendWorker(ctx, queue)
	}
	n.mu.RUnlock()
}

// pingSendWorker drains the pass's target queue until it is empty or the node
// stops, collecting writes that failed so their peers' probes can be
// disarmed. wg-tracked and ctx-bounded: Stop's wg.Wait collects it, and a
// worker caught mid-write finishes that one write attempt (bounded by the
// stream write timeout) before observing ctx and exiting — no leak, and no
// Stop wait beyond what the existing outbound workers already cost.
// On cancel the queue is drained and its never-written targets disarmed:
// abandoning them armed would be the phantom-miss bug again, one pass later.
func (n *Node) pingSendWorker(ctx context.Context, queue <-chan pingTarget) {
	defer n.wg.Done()
	var failed []pingTarget
	defer func() { n.clearFailedPings(failed) }()
	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case target, ok := <-queue:
					if !ok {
						return
					}
					failed = append(failed, target)
				default:
					return
				}
			}
		case target, ok := <-queue:
			if !ok {
				return
			}
			if n.sendEnvelope(target.peer, gossip.Envelope{Type: gossip.TypePing, RequestID: target.requestID}) {
				continue
			}
			failed = append(failed, target)
		}
	}
}

// sendPingTargetsSync is the synchronous send path for unstarted or stopping
// nodes: serial, blocking, with the same failed-write accounting as the pool.
func (n *Node) sendPingTargetsSync(targets []pingTarget) {
	failed := make([]pingTarget, 0, len(targets))
	for _, target := range targets {
		if n.sendEnvelope(target.peer, gossip.Envelope{Type: gossip.TypePing, RequestID: target.requestID}) {
			continue
		}
		failed = append(failed, target)
	}
	n.clearFailedPings(failed)
}

// clearFailedPings disarms probes whose envelope never left the node, so the
// next pass re-probes the peer instead of the failed ping aging into a
// phantom miss. Caller must not hold n.mu.
func (n *Node) clearFailedPings(failed []pingTarget) {
	if len(failed) == 0 {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, target := range failed {
		current := n.peers[target.peer.id]
		if current == target.peer && current.pingPending == target.requestID {
			current.pingPending = ""
			current.pingSentAt = time.Time{}
		}
	}
}

// pruneLists is one prune scan's outcome: peers to drop from topic meshes,
// and the subset whose session must also be closed.
type pruneLists struct {
	meshOnly   []*peerConn
	disconnect []*peerConn
}

// collectPruneLocked consumes expired pings and partitions the affected peers
// into mesh-prune and disconnect lists. Caller must hold n.mu.
func (n *Node) collectPruneLocked(now time.Time) pruneLists {
	lists := pruneLists{
		meshOnly:   make([]*peerConn, 0, len(n.peers)),
		disconnect: make([]*peerConn, 0),
	}
	for _, peer := range n.peers {
		if n.waitingRequested() && peer.relayed {
			// The carrier owns liveness in waiting mode. A probe from the
			// previous active phase must not evict a virtual room member.
			peer.pingPending = ""
			peer.pingSentAt = time.Time{}
			continue
		}
		if !n.waitingRequested() && peer.lastRTT > peerLatencyPruneThreshold {
			lists.meshOnly = append(lists.meshOnly, peer)
			continue
		}
		if peer.pingPending != "" && now.Sub(peer.pingSentAt) > peerPingTimeout {
			peer.pingPending = ""
			peer.pingSentAt = time.Time{}
			peer.pingMisses++
			lists.meshOnly = append(lists.meshOnly, peer)
			if !n.shouldRetainPeerLocked(peer) && peer.pingMisses >= peerDisconnectMissLimit {
				lists.disconnect = append(lists.disconnect, peer)
			}
		}
	}
	return lists
}

// applyPruneLists drops mesh-only peers from every topic mesh and closes the
// sessions of disconnect peers.
func (n *Node) applyPruneLists(lists pruneLists) {
	for _, peer := range lists.meshOnly {
		n.prunePeerFromAllMeshesCurrent(peer.id, peer, meshBlockHealth)
	}
	for _, peer := range lists.disconnect {
		if peer.relayed {
			n.retireUnresponsiveRelayPeer(peer)
		} else {
			peer.closeSession()
		}
	}
}

func (n *Node) probePeerLatency(now time.Time) {
	n.mu.Lock()
	targets := n.collectPingTargetsLocked(now)
	n.mu.Unlock()
	n.sendPingTargets(targets)
}

func (n *Node) pruneHighLatencyPeers() {
	n.mu.Lock()
	lists := n.collectPruneLocked(time.Now())
	n.mu.Unlock()
	n.applyPruneLists(lists)
}

// connTickProbeAndPrune is the maintenance loop's per-second pass: the probe
// and prune scans share one n.mu acquisition instead of two back-to-back
// lock cycles, with the envelope sends and mesh mutations after the unlock —
// the same ordering the standalone functions use. The sends dispatch to the
// bounded ping pool rather than blocking the tick: a stalled peer's
// WritePacket can hold its slot for the full stream write timeout, and this
// pass is on the maintenance loop's critical path.
func (n *Node) connTickProbeAndPrune(now time.Time) {
	n.mu.Lock()
	targets := n.collectPingTargetsLocked(now)
	lists := n.collectPruneLocked(now)
	n.mu.Unlock()
	n.sendPingTargets(targets)
	n.applyPruneLists(lists)
}

// closeSession closes the peer's transport session if it has one. A relayed peer reaches us through a supernode and has NO
// direct session (session is nil), so calling Close on it would panic on a nil
// receiver — this guards it.
func (p *peerConn) closeSession() {
	if p != nil && p.session != nil {
		p.readClosed.Store(true)
		_ = p.session.Close()
		if state := p.replacement.Load(); state != nil && !state.committed.Load() && !state.restored.Load() {
			state.old.closeSession()
		}
	}
}

func (n *Node) maintenanceLoop(ctx context.Context) {
	defer n.wg.Done()
	ticker := time.NewTicker(n.config.Heartbeat())
	defer ticker.Stop()
	connEvery := n.connMaintenanceEvery()
	// Conn-maintenance phases. Each job class keeps its own counter and fires
	// when the counter wraps its interval; the counters start at staggered
	// offsets so dial/promote/subs sweeps do not share a wake-up beat, and a
	// node-derived offset jitters WHICH conn-tick each phase lands on — so a
	// fleet of 100 peers does not redial, re-promote, and re-announce in
	// lockstep. See maintenancePhaseOffset.
	dialPhase := n.maintenancePhaseOffset(maintenancePhaseDialEvery)
	promotePhase := n.maintenancePhaseOffset(maintenancePhasePromoteEvery)
	subsPhase := n.maintenancePhaseOffset(maintenancePhaseSubsEvery)
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.activity.maintenanceWake:
			if n.waitingRequested() {
				ticker.Reset(time.Millisecond)
			} else {
				ticker.Reset(n.config.Heartbeat())
			}
			continue
		case <-ticker.C:
			if n.waitingRequested() {
				n.connTickProbeAndPrune(time.Now())
				n.sweepKnownPeers(time.Now())
				n.refreshWaitingPresence(time.Now())
				ticker.Reset(n.waitingProbeDelay(time.Now()))
				continue
			}
			ticks := atomic.AddUint64(&n.heartbeat, 1)
			// Pub/sub mesh upkeep and supernode-status broadcasts run at the
			// gossip heartbeat, which a chat client may set very low (e.g. 250ms)
			// for responsiveness. These are cheap and event-driven — they only
			// emit on an actual change — so their cadence is fine to keep fast.
			n.evaluateMeshDeliveryDeficits(time.Now())
			for _, channel := range n.pubsub.SnapshotLocal() {
				n.maintainTopicMesh(channel)
			}
			n.refreshSupernodeStatus()
			if ticks%supernodeReannounceEveryTicks == 0 {
				n.reannounceSupernodeStatus()
			}
			// Peer/connection upkeep runs at ~1s regardless of the gossip
			// heartbeat. Running score decay and prune/reconnect every tick at a
			// 250ms heartbeat aged peers ~4x too fast and flapped otherwise-
			// healthy connections continuously.
			if ticks%connEvery != 0 {
				continue
			}
			// Health checks are cheap and mostly no-op; they run every
			// conn-tick (~1s).
			n.scoring.Tick()
			// Probe + high-latency prune in one locked pass; the low-score
			// prune collects ids under RLock and scores them only after
			// releasing it (peerScore must never run under n.mu).
			n.connTickProbeAndPrune(time.Now())
			n.pruneLowScoringPeers()
			n.pruneStaleRelayRoutes()
			// Reclaim outbound queues orphaned by the eviction/relay paths
			// that delete peers without removePeer; one bounded pass per
			// conn-tick. See sweepOrphanOutboundQueues.
			n.sweepOrphanOutboundQueues()
			// The known-peers directory sweep self-throttles internally
			// (knownPeersSwept, once per knownPeerSweepEvery), so calling it on
			// every conn-tick is a timestamp check — the walk only runs on its
			// own cadence. Bounding the directory here is what keeps the dial
			// pass's candidate scan O(catalog) instead of O(ever-grown).
			n.sweepKnownPeers(time.Now())
			// Dials (known peers, explicit targets, bootstrap seeds): every
			// maintenancePhaseDialEvery conn-ticks. A dial pass costs a
			// lock-guarded snapshot plus up to DOut asynchronous handshakes;
			// running it every second had every node re-attempting the same
			// backoff-eligible peers as soon as their cooldowns expired,
			// together.
			if dialPhase++; dialPhase%maintenancePhaseDialEvery == 0 {
				n.closeSpentProbes(time.Now())
				n.refreshStaticPeerSeeds(time.Now())
				n.connectKnownPeers()
				n.dialExplicitTargets()
				n.connectBootstrapSeeds(ctx)
			}
			// Relay promotion: every maintenancePhasePromoteEvery conn-ticks.
			// Promotion targets are already reachable via relay, so nobody is
			// waiting on a faster cadence.
			if promotePhase++; promotePhase%maintenancePhasePromoteEvery == 0 {
				n.promoteRelayPeers()
			}
			// Subscription re-announce: every maintenancePhaseSubsEvery
			// conn-ticks. Event paths (Subscribe, new-peer join via
			// sendKnownPeerSnapshot) announce immediately; this is only the
			// safety net for envelopes lost in flight.
			if subsPhase++; subsPhase%maintenancePhaseSubsEvery == 0 {
				n.refreshLocalSubscriptions()
			}
		}
	}
}

// connMaintenanceEvery returns how many heartbeat ticks make up ~1s, so
// peer/connection maintenance runs about once a second no matter how fast the
// gossip heartbeat is configured.
func (n *Node) connMaintenanceEvery() uint64 {
	hb := n.config.Heartbeat()
	if hb <= 0 {
		return 1
	}
	if every := uint64(time.Second / hb); every > 1 {
		return every
	}
	return 1
}

// maintenancePhaseOffset returns the initial value for a phase counter so that
// maintenance jobs with an every-N cadence start staggered across nodes. The
// offset is derived from the node's own peer id, so it is stable across
// restarts, needs no extra state, and does not require a per-tick RNG; two
func (n *Node) maintenancePhaseOffset(every uint64) uint64 {
	if every <= 1 {
		return 0
	}
	var h uint64
	for _, b := range []byte(n.localPeerID()) {
		h = h*131 + uint64(b)
	}
	// Fold the interval in so two phases with related periods (5 vs 10 vs 30)
	// decorrelate: a hash of the peer id alone makes every offset a residue of
	// the same number, and the phases line up again on a shared beat.
	h = h*131 + every
	return h % every
}

func (n *Node) pruneLowScoringPeers() {
	// Snapshot the peer ids only; the scores are computed after the RLock is
	// released. peerScore may run an application scoring callback, and that
	// callback must never be invoked while n.mu is held (the node_peer_
	// discovery.go:76 invariant): a blocking callback holding RLock stalls
	// every writer on the hot envelope path.
	n.mu.RLock()
	peers := make([]*peerConn, 0, len(n.peers))
	for _, peer := range n.peers {
		peers = append(peers, peer)
	}
	n.mu.RUnlock()
	for _, peer := range peers {
		if n.peerScore(peer.id) < 0 {
			n.prunePeerFromAllMeshesCurrent(peer.id, peer, meshBlockScore)
		}
	}
}

type meshBlockReason uint8

const (
	meshBlockHealth meshBlockReason = iota
	meshBlockScore
)

func (n *Node) prunePeerFromAllMeshes(peerID string, reason meshBlockReason) {
	n.prunePeerFromAllMeshesCurrent(peerID, nil, reason)
}

// A captured health scan must not prune a replacement admitted under the same ID.
func (n *Node) prunePeerFromAllMeshesCurrent(peerID string, expected *peerConn, reason meshBlockReason) {
	until := time.Now().Add(n.peerPruneBackoff())
	n.mu.Lock()
	peer := n.peers[peerID]
	if expected != nil && (peer != expected || (reason == meshBlockHealth && peer.relayed && n.waitingRequested())) {
		n.mu.Unlock()
		return
	}
	if peer != nil {
		blocked := &peer.meshBlocked
		if reason == meshBlockScore {
			blocked = &peer.meshScoreBlocked
		}
		if until.After(*blocked) {
			*blocked = until
		}
	}
	var pruned []string
	for _, channel := range n.pubsub.SnapshotLocal() {
		if n.pubsub.InMesh(channel, peerID) {
			n.pubsub.SetMeshPeer(channel, peerID, false)
			pruned = append(pruned, channel)
		}
	}
	n.mu.Unlock()
	for _, channel := range pruned {
		if peer != nil {
			n.sendEnvelope(peer, gossip.Envelope{Type: gossip.TypePrune, Channel: channel})
		}
	}
}

func (n *Node) peerProbeInterval() time.Duration {
	interval := peerProbeIntervalFloor
	if heartbeat := n.config.Heartbeat(); heartbeat > interval {
		interval = heartbeat
	}
	return interval
}

func (n *Node) peerPruneBackoff() time.Duration {
	backoff := n.peerProbeInterval()
	if backoff < 30*time.Second {
		return 30 * time.Second
	}
	return backoff
}
