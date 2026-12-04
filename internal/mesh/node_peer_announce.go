package mesh

import (
	"encoding/json"
	"net"
	"net/netip"
	"sort"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
)

func (n *Node) sendEnvelope(peer *peerConn, env gossip.Envelope) bool {
	return n.sendEnvelopeWire(peer, env, nil)
}

// sendEnvelopeWire sends one envelope to one peer, reusing the caller's
// marshaled wire bytes when wire is non-nil. A broadcast marshals an envelope
// once for all N targets instead of once per peer — a 100-peer mesh paid
// ~100 marshals per heartbeat announcement for the same bytes — while a nil
// wire marshals here, so single-send callers keep the old lazy shape.
// Relayed peers re-seal the envelope themselves and ignore the wire.
func (n *Node) sendEnvelopeWire(peer *peerConn, env gossip.Envelope, wire []byte) bool {
	if peer == nil {
		return false
	}
	if n.isPeerGraylisted(peer.id) {
		return false
	}
	if peer.relayed {
		return n.sendRelayedEnvelope(peer, env)
	}
	return n.sendDirectEnvelopeWire(peer, env, wire)
}

// sendDirectEnvelope is the lazy-wire form of sendDirectEnvelopeWire: it
// marshals at send time. It stays because the relay payload path builds its
// own envelope per send and deliberately bypasses the graylist gate
// sendEnvelope applies.
func (n *Node) sendDirectEnvelope(peer *peerConn, env gossip.Envelope) bool {
	return n.sendDirectEnvelopeWire(peer, env, nil)
}

func (n *Node) sendDirectEnvelopeWire(peer *peerConn, env gossip.Envelope, wire []byte) bool {
	peer = carrierWritePeer(peer, env.Type)
	if peer == nil || peer.session == nil {
		return false
	}
	if wire == nil {
		var err error
		if wire, err = json.Marshal(env); err != nil {
			return false
		}
	}
	return peer.session.WritePacket(wire) == nil
}

// snapshotCatalogCap bounds how much of the directory a joining peer is handed
// in one shot. The snapshot fires once per new session, but on a 100-peer mesh
// the full catalog is a hundred announcements back to back on the accept path
// — the join storm, paid by every node a newcomer attaches to. Two DHigh
// worth of fresh contacts is enough to bootstrap from (the joiner grafts and
// gossips for the rest); the cap turns the storm into a bounded burst.
const snapshotCatalogCap = 24

func (n *Node) sendKnownPeerSnapshot(peer *peerConn) {
	if peer == nil || !n.canSharePeerExchangeWithPeer(peer.id) {
		return
	}
	n.sendOrEnqueue(peer, n.peerAnnouncementEnvelope(n.localKnownPeer()))
	if n.restrained() {
		n.announceLocalSubscriptionsToPeer(peer)
		return
	}

	n.mu.RLock()
	known := make([]knownPeer, 0, len(n.knownPeers))
	for _, info := range n.knownPeers {
		known = append(known, info)
	}
	n.mu.RUnlock()
	// Freshest first — lastSeen desc, id as the tie-break — so a joiner gets
	// the contacts most likely to still be there rather than the first hundred
	// a map walk happened to yield.
	sort.Slice(known, func(i, j int) bool {
		if !known[i].lastSeen.Equal(known[j].lastSeen) {
			return known[i].lastSeen.After(known[j].lastSeen)
		}
		return known[i].id < known[j].id
	})
	if len(known) > snapshotCatalogCap {
		known = known[:snapshotCatalogCap]
	}
	for _, info := range known {
		if info.id == peer.id || info.addr == "" {
			continue
		}
		n.sendOrEnqueue(peer, n.peerAnnouncementEnvelope(info))
	}
	n.announceLocalSubscriptionsToPeer(peer)
}

func (n *Node) announceLocalSubscription(channel string) {
	if !validChannel(channel) {
		return
	}
	now := time.Now()
	n.mu.RLock()
	peers := make([]*peerConn, 0, len(n.peers))
	for _, peer := range n.peers {
		peers = append(peers, peer)
	}
	n.mu.RUnlock()
	for _, peer := range peers {
		if !n.canGossipWithPeer(peer.id) || !n.healthyForTopicClaim(peer.id) {
			continue
		}
		// Record announcements as sends too, so speculative retries obey the
		// same bound. Refusals and fresh subscription claims are topic-scoped.
		if !n.meshGraftEligible(peer.id, channel, now) {
			continue
		}
		if n.sendOrEnqueue(peer, gossip.Envelope{Type: gossip.TypeGraft, Channel: channel}) {
			n.markMeshGrafted(peer, channel, now)
		}
	}
}

// introduceSelfTo tells a peer that just joined what we are, immediately.
//
// Capabilities are never taken from a plain peer-announce — deliberately, since
// anyone could claim them — so a peer learns we are publicly reachable only from
// a signed SupernodeAnnounce. refreshSupernodeStatus emits one on a status
// CHANGE, and reannounceSupernodeStatus re-broadcasts periodically; a peer that
// joins in between waits for the next tick to find out what it is attached to.
//
// The overlay makes that wait expensive: only a peer known to be publicly
// reachable becomes a routing contact, so until this lands the joiner has an
// empty table — nobody to look up through and nobody to publish to, and since
// publishing needs the same table a lookup does, the layer cannot bootstrap at
// all. Sending it on join costs one envelope and removes the wait.
func (n *Node) introduceSelfTo(peer *peerConn) {
	if peer == nil {
		return
	}
	info := n.localKnownPeer()
	if info.id == "" || info.addr == "" || !info.relayCapable {
		return // nothing trustworthy to say yet
	}
	n.sendOrEnqueue(peer, n.signSupernodeEnvelope(gossip.Envelope{
		Type:                   gossip.TypeSupernodeAnnounce,
		AdvertisedPeerID:       info.id,
		AdvertisedAddr:         info.addr,
		AdvertisedNATType:      string(info.natType),
		AdvertisedReachable:    info.publicReachable,
		AdvertisedRelayCapable: true,
	}))
}

func (n *Node) announceLocalSubscriptionsToPeer(peer *peerConn) {
	if peer == nil || !n.canGossipWithPeer(peer.id) {
		return
	}
	now := time.Now()
	for _, channel := range n.pubsub.SnapshotLocal() {
		if !validChannel(channel) {
			continue
		}
		// A joiner gets one speculative GRAFT per channel per retry window.
		// Both topic refusal and peer-wide health exclusion remain in force.
		if !n.healthyForTopicClaim(peer.id) || !n.meshGraftEligible(peer.id, channel, now) {
			continue
		}
		if n.sendOrEnqueue(peer, gossip.Envelope{Type: gossip.TypeGraft, Channel: channel}) {
			n.markMeshGrafted(peer, channel, now)
		}
	}
}

// Subscription interest permits own publishing outside the mesh. A mildly
// negative P6 score must not prevent two household peers learning that interest;
// actual mesh admission still checks its independent non-negative baseline.
func (n *Node) healthyForTopicClaim(peerID string) bool {
	n.mu.RLock()
	current := snapshotMeshCandidate(n.peers[peerID], time.Now())
	n.mu.RUnlock()
	return current.healthy()
}

func (n *Node) refreshLocalSubscriptions() {
	// The safety net re-announces to every peer on the same cadence.
	// announceLocalSubscriptionsToPeer applies retry, topic refusal and health
	// gates, so this pass converges to one GRAFT per channel
	// per peer per window instead of re-flooding all channels to all peers.
	n.mu.RLock()
	peers := make([]*peerConn, 0, len(n.peers))
	for _, peer := range n.peers {
		peers = append(peers, peer)
	}
	n.mu.RUnlock()
	if len(peers) == 0 {
		return
	}
	for _, peer := range peers {
		n.announceLocalSubscriptionsToPeer(peer)
	}
}

func (n *Node) broadcastPeerAnnouncement(info knownPeer, excludePeerID string) {
	if info.id == "" || info.addr == "" {
		return
	}
	n.broadcastToAll(n.peerAnnouncementEnvelope(info), excludePeerID)
}

func (n *Node) peerAnnouncementEnvelope(info knownPeer) gossip.Envelope {
	env := gossip.Envelope{
		Type:                   gossip.TypePeerAnnounce,
		AdvertisedPeerID:       info.id,
		AdvertisedAddr:         info.addr,
		AdvertisedNATType:      string(info.natType),
		AdvertisedReachable:    info.publicReachable,
		AdvertisedRelayCapable: info.relayCapable,
		AdvertisedNoiseStatic:  append([]byte(nil), info.noiseStatic...),
	}
	info.onion.applyTo(&env)
	if info.id == n.localPeerID() {
		return n.signPeerAnnouncementEnvelope(env)
	}
	env.AdvertisedSignature = append([]byte(nil), info.signature...)
	return env
}

func (n *Node) localKnownPeer() knownPeer {
	profile := n.natProfile.Load().(nat.Profile)
	return knownPeer{
		id:              n.localPeerID(),
		addr:            n.advertisedListenAddr(),
		direct:          true,
		verified:        true,
		bootstrap:       false,
		lan:             false,
		natType:         profile.Type,
		natTrusted:      true,
		publicReachable: profile.PublicReachable,
		relayCapable:    n.supernodeReady(profile),
		lastSeen:        time.Now(),
		noiseStatic:     n.identity.NoiseStaticPublic(),
		onion:           n.localOnionAdvert(),
	}
}

func (n *Node) handlePeerAnnounce(peer *peerConn, env gossip.Envelope) {
	n.handleKnownPeerEnvelope(peer, env, gossip.TypePeerAnnounce)
}

func (n *Node) handleSupernodeStatus(peer *peerConn, env gossip.Envelope, relayCapable bool) {
	n.mu.RLock()
	previouslyTrusted := n.isTrustedRelayCandidateLocked(env.AdvertisedPeerID)
	n.mu.RUnlock()
	env.AdvertisedRelayCapable = relayCapable
	n.handleKnownPeerEnvelope(peer, env, env.Type)
	n.signalWaitingCandidate(env.AdvertisedPeerID, previouslyTrusted)
}

func directSenderMatches(peer *peerConn, env gossip.Envelope) bool {
	return peer != nil && env.AdvertisedPeerID == peer.id
}

// isLoopbackAddr reports whether a host:port advertises a loopback host.
func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	return isLoopbackHost(host)
}

// peerOnLoopback reports whether the peer we received an announcement from is
// itself on loopback — the only context where a loopback advertisement is real.
func peerOnLoopback(peer *peerConn) bool {
	return peer != nil && isLoopbackAddr(peer.addr)
}

// sameHostIP reports whether two host:port addresses share the same host,
// ignoring the port — so an ephemeral port flip on the same peer is not treated
// as an address change worth re-flooding to the whole network.
func sameHostIP(a, b string) bool {
	ha, _, err := net.SplitHostPort(a)
	if err != nil {
		ha = a
	}
	hb, _, err := net.SplitHostPort(b)
	if err != nil {
		hb = b
	}
	return ha == hb
}

// announceSelfToPeers is the accept path's own-identity fan-out, gated by the
// same per-advertised-peer cooldown that caps every other re-flood: one
// broadcast per announceForwardCooldown, whatever the join rate.
//
// The accept path used to broadcast our self-announce on EVERY
// registerPeerFrom — one envelope per connected peer per join. On a
// 100-peer simultaneous join that is N×(N-1) ≈ 9800 envelopes from one node
// in one instant, each carrying state that had NOT changed (a real change
// takes the refreshExternalAddress / refreshSupernodeStatus paths and
// broadcasts immediately, gate or no gate), and each one burning the
// RECIPIENT'S inbound announceBudget before dying at the meaningfulChange
// gate — the flood's only product was drained budgets for the
// announcements that mattered.
//
// The joiner itself is never the audience: it is excluded from the broadcast
// and receives our self-announce as the first envelope of
// sendKnownPeerSnapshot regardless. The audience is peers that already hold
// our entry, so the cooldown costs them one redundant copy per 10s window —
// the same trade every other announce dedup here makes. The local id is a
// safe key for the shared table: handleKnownPeerEnvelope refuses
// self-advertisements outright, so the forward gate never writes it.
func (n *Node) announceSelfToPeers(excludePeerID string) {
	if !n.shouldForwardAnnounce(n.localPeerID()) {
		return
	}
	n.broadcastPeerAnnouncement(n.localKnownPeer(), excludePeerID)
}

// announceForwardCooldown bounds how often one peer's state may be re-flooded.
const announceForwardCooldown = 10 * time.Second

// announceForwardsSweepInterval is how often a forwarding pass prunes expired
// announceForwards entries. Without it the throttle map grows by one entry per
// peer this node has ever heard an announcement about, alive or not — a slow
// leak on a mesh with churn, and a peer that returns is throttled by a stale
// entry it left behind on its last visit.
const announceForwardsSweepInterval = 60 * time.Second

// shouldForwardAnnounce caps re-flooding at one message per advertised peer per
// cooldown, and reports whether this one may go.
//
// The meaningfulChange gate above is state-based: it forwards when the arriving
// announcement disagrees with what we hold. That assumes the disagreement gets
// settled, and it does not. A forwarding node substitutes its OWN view of the
// peer's capabilities and strips the signature whenever it differs, so the next
// hop cannot verify it, keeps its own value instead, and disagrees straight
// back. Two nodes then correct each other forever, each correction flooding
// every peer they have.
//
// That is not theoretical. A relay with seven peers took 21,808 supernode
// announcements in two minutes — against 29 pings — and threw away 142,125
// packets in one of them, all on the stream it reads itself. The pings lost in
// that flood are why healthy sessions die at six misses.
//
// The cure for the disagreement is to fix the trust rules so a forward stays
// verifiable, which is not a 5am change. This bounds the blast radius instead:
// even a permanent oscillation now costs one message per peer per cooldown.
func (n *Node) shouldForwardAnnounce(advertisedPeerID string) bool {
	if n.restrained() {
		return false
	}
	if advertisedPeerID == "" {
		return false
	}
	now := time.Now()
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sweepStalePeerStateLocked(now)
	if last, ok := n.announceForwards[advertisedPeerID]; ok && now.Sub(last) < announceForwardCooldown {
		return false
	}
	n.announceForwards[advertisedPeerID] = now
	return true
}

// sweepStalePeerStateLocked prunes peer-keyed dedup maps that no maintenance
// pass owns: announceForwards entries past their cooldown, and iwantAsks /
// iwantServes entries past their cooldown — for peers still connected; a peer
// that has left takes its ask and serve dedup with it, so a churn-heavy mesh
// does not grow one map entry per peer it has ever gossiped with, and a peer
// that returns is neither throttled by a stale entry nor served one for free.
// Callers hold n.mu. The sweep itself runs at most once per
// announceForwardsSweepInterval, so the prune cost amortizes to a map walk
// once a minute instead of charging every announcement.
func (n *Node) sweepStalePeerStateLocked(now time.Time) {
	if now.Sub(n.announceSwept) < announceForwardsSweepInterval {
		return
	}
	n.announceSwept = now
	for id, ts := range n.announceForwards {
		if now.Sub(ts) > announceForwardCooldown {
			delete(n.announceForwards, id)
		}
	}
	for peerID, asks := range n.iwantAsks {
		if n.peers[peerID] == nil {
			delete(n.iwantAsks, peerID)
			continue
		}
		for id, ts := range asks {
			if now.Sub(ts) > iwantAskCooldown {
				delete(asks, id)
			}
		}
		if len(asks) == 0 {
			delete(n.iwantAsks, peerID)
		}
	}
	for peerID, served := range n.iwantServes {
		if n.peers[peerID] == nil {
			delete(n.iwantServes, peerID)
			continue
		}
		for id, ts := range served {
			if now.Sub(ts) > iwantServeCooldown {
				delete(served, id)
			}
		}
		if len(served) == 0 {
			delete(n.iwantServes, peerID)
		}
	}
}

func (n *Node) handleKnownPeerEnvelope(peer *peerConn, env gossip.Envelope, forwardType gossip.EnvelopeType) {
	// Validate once here: key admission, directory updates and forwarding must
	// consume the same result. Peer signatures do not authenticate NAT claims.
	validSignedAnnouncement := false
	trustCapabilities := false
	if forwardType == gossip.TypePeerAnnounce {
		validSignedAnnouncement = verifyPeerAnnouncementSignature(env, n.verifyAnnouncementSignature)
		if validSignedAnnouncement {
			n.rememberPeerSelfAnnouncement(peer, env)
		}
	} else {
		trustCapabilities = verifySupernodeStatusEnvelope(env, n.verifyAnnouncementSignature)
		if !trustCapabilities {
			if peer != nil {
				n.scoring.PenalizeInvalid(peer.id)
			}
			return
		}
	}
	verifiedEnvelope := directSenderMatches(peer, env) && (validSignedAnnouncement || trustCapabilities)
	if env.AdvertisedPeerID == "" || env.AdvertisedAddr == "" || env.AdvertisedPeerID == n.localPeerID() {
		return
	}
	// On the shared substrate a peer that advertises a loopback address is
	// unreachable to everyone else — storing it just pollutes the directory and
	// re-gossips junk network-wide. Drop it unless the announcement arrives over
	// a loopback path (a genuine local/offline test, where loopback is real).
	if isLoopbackAddr(env.AdvertisedAddr) && !peerOnLoopback(peer) {
		return
	}
	trustedSelfAnnouncement := peer != nil && env.AdvertisedPeerID == peer.id
	if forwardType == gossip.TypePeerAnnounce {
		if !trustedSelfAnnouncement && !verifiedEnvelope && !validSignedAnnouncement {
			return
		}
	}
	changed := false
	var learned knownPeer
	n.mu.Lock()
	current, ok := n.knownPeers[env.AdvertisedPeerID]
	addr := preferredKnownPeerAddr(current, env.AdvertisedAddr)
	liveSessionAddr := ""
	if peer != nil && env.AdvertisedPeerID == peer.id {
		liveSessionAddr = peer.addr
	}
	if shouldFreezeDirectKnownPeerAddr(current, env.AdvertisedAddr, liveSessionAddr) {
		addr = current.addr
	}
	lan := current.lan && knownPeerAddrRank(addr) <= 1
	verified := current.verified || verifiedEnvelope || (peer != nil && env.AdvertisedPeerID == peer.id)
	thirdPartyDialable := current.thirdPartyDialable && current.addr == addr
	if verified {
		thirdPartyDialable = true
	} else if validSignedAnnouncement && !trustedSelfAnnouncement && env.AdvertisedAddr == addr {
		thirdPartyDialable = thirdPartyAnnouncementDialable(peer, env.AdvertisedAddr)
	}
	natType := current.natType
	natTrusted := current.natTrusted
	publicReachable := current.publicReachable
	relayCapable := current.relayCapable
	if trustCapabilities {
		natType = nat.Type(env.AdvertisedNATType)
		natTrusted = true
		publicReachable = env.AdvertisedReachable
		relayCapable = env.AdvertisedRelayCapable
	}
	signature := knownPeerSignature(current, addr, env, verifiedEnvelope || validSignedAnnouncement)
	predictionObservations := current.predictionObservations
	if peer != nil && env.AdvertisedPeerID == peer.id {
		predictionObservations = appendObservation(predictionObservations, liveSessionAddr)
	}
	noiseStatic := knownPeerNoiseStaticFromEnvelope(current, env, verifiedEnvelope || validSignedAnnouncement)
	onionInfo := onionAdvertFromEnvelope(current.onion, env, n.verifyAnnouncementSignature)
	if !ok || !current.onion.equal(onionInfo) || current.addr != addr || !current.direct || current.verified != verified || current.thirdPartyDialable != thirdPartyDialable || current.natType != natType || current.natTrusted != natTrusted || current.publicReachable != publicReachable || current.relayCapable != relayCapable || !equalBytes(current.noiseStatic, noiseStatic) || !equalBytes(current.signature, signature) {
		direct := false
		if ok && current.direct {
			direct = true
		}
		bootstrap := current.bootstrap
		if peer != nil && peer.outbound && env.AdvertisedPeerID == peer.id && peer.bootstrap {
			bootstrap = true
		}
		learned = knownPeer{
			id:                     env.AdvertisedPeerID,
			addr:                   addr,
			direct:                 direct,
			verified:               verified,
			bootstrap:              bootstrap,
			lan:                    lan,
			natType:                natType,
			natTrusted:             natTrusted,
			publicReachable:        publicReachable,
			relayCapable:           relayCapable,
			lastSeen:               time.Now(),
			observations:           appendObservation(current.observations, env.AdvertisedAddr),
			predictionObservations: predictionObservations,
			noiseStatic:            noiseStatic,
			signature:              signature,
			thirdPartyDialable:     thirdPartyDialable,
			onion:                  onionInfo,
		}
		n.knownPeers[env.AdvertisedPeerID] = learned
		n.wakeExplicitTargetLocked(env.AdvertisedPeerID)
		changed = true
	}
	n.mu.Unlock()
	// Offer the peer to the overlay the moment we learn it is routable, rather
	// than waiting for the 30s republish pass that used to be the only thing
	// that filled the table. A DM subscribes and looks for its counterpart
	// within seconds of the node starting, so every lookup in that first window
	// queried an empty table and could only return nothing — while the peers it
	// needed were already known. The table guards itself, so this stays outside
	// the node lock.
	if changed {
		n.noteOverlayContact(learned, nil)
	}
	// Re-flood a peer announcement only on a MEANINGFUL change — a new peer, or
	// a change in capability / reachability / NAT type / identity / IP. A bare
	// port flip (symmetric-NAT and ephemeral-egress peers churn their source
	// port constantly) is useless to everyone else — you cannot dial an
	// ephemeral port — yet re-broadcasting each flip to every peer turned the
	// shared substrate into a gossip storm (large sustained egress). The local
	// directory still records the latest addr above; we just do not re-flood it.
	meaningfulChange := !ok ||
		current.natType != natType ||
		current.natTrusted != natTrusted ||
		current.publicReachable != publicReachable ||
		current.relayCapable != relayCapable ||
		!equalBytes(current.noiseStatic, noiseStatic) ||
		!current.onion.equal(onionInfo) ||
		!sameHostIP(current.addr, addr)
	if changed && meaningfulChange && n.shouldForwardAnnounce(env.AdvertisedPeerID) {
		advertisedSignature := append([]byte(nil), env.AdvertisedSignature...)
		if forwardType != gossip.TypePeerAnnounce && (nat.Type(env.AdvertisedNATType) != natType || env.AdvertisedReachable != publicReachable || env.AdvertisedRelayCapable != relayCapable) {
			// We disagree with this announcement and cannot vouch for our own
			// version of it: the signature covers the sender's claims, not ours.
			//
			// This used to forward our view with the signature stripped, and that
			// is the flood. The next hop cannot verify an unsigned claim, so it
			// keeps its own value and corrects us straight back — two nodes
			// disagreeing forever, every correction going to every peer. One relay
			// took 21,808 of these in two minutes against 29 pings and threw away
			// 142,125 packets, which is why sessions with healthy connections die
			// at six missed pings.
			//
			// A signed announcement is self-authenticating and gets relayed
			// verbatim (our values equal the envelope's whenever we trust it, so
			// the branch above is not taken). One we do not trust is not ours to
			// re-tell.
			return
		}
		excludePeerID := ""
		if peer != nil {
			excludePeerID = peer.id
		}
		forward := gossip.Envelope{
			Type:                   forwardType,
			AdvertisedPeerID:       env.AdvertisedPeerID,
			AdvertisedAddr:         env.AdvertisedAddr,
			AdvertisedNATType:      string(natType),
			AdvertisedReachable:    publicReachable,
			AdvertisedRelayCapable: relayCapable,
			AdvertisedNoiseStatic:  noiseStatic,
			AdvertisedSignature:    advertisedSignature,
		}
		onionInfo.applyTo(&forward)
		n.forwardPeerAnnouncement(forward, excludePeerID)
	}
}

func knownPeerSignature(current knownPeer, addr string, env gossip.Envelope, valid bool) []byte {
	if valid && env.AdvertisedAddr == addr {
		return append([]byte(nil), env.AdvertisedSignature...)
	}
	if current.addr == addr {
		return append([]byte(nil), current.signature...)
	}
	return nil
}

func thirdPartyAnnouncementDialable(peer *peerConn, addr string) bool {
	if knownPeerAddrRank(addr) >= 3 {
		return true
	}
	if peer == nil || peer.addr == "" {
		return false
	}
	return sameHostPortHost(peer.addr, addr)
}

func sameHostPortHost(a, b string) bool {
	aHost, _, err := net.SplitHostPort(a)
	if err != nil {
		return false
	}
	bHost, _, err := net.SplitHostPort(b)
	if err != nil {
		return false
	}
	aIP, err := netip.ParseAddr(aHost)
	if err != nil {
		return false
	}
	bIP, err := netip.ParseAddr(bHost)
	if err != nil {
		return false
	}
	return aIP.Unmap() == bIP.Unmap()
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func knownPeerNoiseStaticFromEnvelope(current knownPeer, env gossip.Envelope, valid bool) []byte {
	if valid && len(env.AdvertisedNoiseStatic) == 32 {
		return append([]byte(nil), env.AdvertisedNoiseStatic...)
	}
	return append([]byte(nil), current.noiseStatic...)
}
