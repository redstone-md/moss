package mesh

import (
	"context"
	"encoding/hex"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/overlay"
)

const (
	// anonymousTick paces a hidden node's carrier upkeep and host lookups.
	anonymousTick = time.Second
	// anonymousRediscoverEvery is how often a guest that already reaches a
	// host looks again, to find hosts that came online since: one record TTL.
	anonymousRediscoverEvery = overlay.DefaultRecordTTL
	// anonymousSeedBackoff spaces redials of a seed that failed.
	anonymousSeedBackoff = 30 * time.Second
	// anonymousWalkDepth bounds how many of the nearest seeds a guest tries
	// before it pauses, so a missing host costs a few cores, not the catalog.
	anonymousWalkDepth = 4
	// anonymousWalkPauseMax caps the doubling pause between fruitless walks.
	anonymousWalkPauseMax = 5 * time.Minute
	// anonymousUnreachedRetry spaces lookups while verified host records
	// name hosts the guest cannot reach: usually a host that just stopped,
	// whose record outlives it and whose replacement may publish any moment.
	anonymousUnreachedRetry = 3 * time.Second
)

// anonymousCarrierState is the carrier loop's own bookkeeping; only the loop
// goroutine touches it.
type anonymousCarrierState struct {
	failed     map[string]time.Time // seed address -> earliest redial
	barren     map[string]struct{}  // guest: seeds whose lookup found no host
	nextLookup time.Time            // guest: end of the pause after a fruitless walk
	rediscover time.Time            // guest: next look while it reaches a host
	idleWalks  int                  // guest: fruitless walks in a row
	published  string               // host: attachments last published
}

// anonymousLoop keeps a hidden node attached and, for a guest, connected to the
// room's hosts. It is an active worker: waiting mode cancels it, and the
// waiting lifecycle keeps a host's carrier and record instead.
//
// Overlay lookups only ask cores a node already holds a session with, and
// cores do not replicate records. Hosts and guests therefore attach to the
// seeds nearest the room's lookup key first: two nodes that know the same
// cores pick the same ones, which is where the host record is stored and
// where guests look for it.
func (n *Node) anonymousLoop(ctx context.Context) {
	defer n.wg.Done()
	state := anonymousCarrierState{failed: make(map[string]time.Time), barren: make(map[string]struct{})}
	ticker := time.NewTicker(anonymousTick)
	defer ticker.Stop()
	for {
		if n.anon.role == anonymousHost {
			n.hostCarrierStep(ctx, &state, time.Now())
		} else {
			n.guestDiscoveryStep(ctx, &state, time.Now())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// orderedSeeds lists the pinned cores nearest the lookup key first. The
// distance is taken to a hash of each core's configured address rather than
// its id, so every node with the same pinned list orders it the same way
// whether or not it has met those cores yet.
func (a *anonymousPosture) orderedSeeds() []string {
	seen := make(map[string]struct{})
	ordered := make([]string, 0)
	for _, addr := range a.seeds {
		if _, dup := seen[addr]; dup || addr == "" || addr == anonymousPlaceholderAddr {
			continue
		}
		seen[addr] = struct{}{}
		ordered = append(ordered, addr)
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return overlay.Closer(a.lookupKey, overlay.ChannelKey("anonymous-core|"+ordered[i]), overlay.ChannelKey("anonymous-core|"+ordered[j]))
	})
	return ordered
}

// dialNextSeed attaches to the first of seeds not yet attached, failed
// recently or skipped. One dial per step keeps the walk sequential.
func (n *Node) dialNextSeed(ctx context.Context, state *anonymousCarrierState, now time.Time, seeds []string, skip func(string) bool) bool {
	for _, addr := range seeds {
		if n.hasPeerAddr(addr) || now.Before(state.failed[addr]) || (skip != nil && skip(addr)) {
			continue
		}
		dialCtx, cancel := withTimeout(ctx, n.config.HandshakeTimeout())
		err := n.connectPeer(dialCtx, addr)
		cancel()
		if err == nil && n.hasPeerAddr(addr) {
			return true
		}
		state.failed[addr] = now.Add(anonymousSeedBackoff)
	}
	return false
}

// hostCarrierStep keeps a host on up to anonymousMaxCarriers cores, one while
// its parent waits, and has its record republished whenever that set changes.
func (n *Node) hostCarrierStep(ctx context.Context, state *anonymousCarrierState, now time.Time) {
	want := anonymousMaxCarriers
	if n.anon.parentWaiting() {
		want = 1
	}
	carriers := slices.Sorted(maps.Keys(n.carrierAddrs()))
	if len(carriers) < want {
		n.dialNextSeed(ctx, state, now, n.anon.orderedSeeds(), nil)
	}
	for _, id := range carriers[min(want, len(carriers)):] {
		n.dropCarrier(id)
	}
	if attachments := strings.Join(n.carrierAttachments(), ","); attachments != state.published {
		state.published = attachments
		select {
		case n.overlayRepublish <- struct{}{}:
		default:
		}
	}
}

// guestDiscoveryStep looks the host record up at the guest's carriers and
// reaches every verified host. A carrier that holds no verified record is
// dropped for the next of the anonymousWalkDepth seeds nearest the key; a walk
// that finds no host pauses, longer each time, before the next one.
func (n *Node) guestDiscoveryStep(ctx context.Context, state *anonymousCarrierState, now time.Time) {
	// A guest that lost every host (one restarted under a fresh identity)
	// looks again at once instead of waiting out the rediscovery period;
	// only a fruitless walk pauses it.
	if now.Before(state.nextLookup) || (now.Before(state.rediscover) && n.reachesAnonymousHost()) {
		return
	}
	seeds := n.anon.orderedSeeds()
	seeds = seeds[:min(len(seeds), anonymousWalkDepth)]
	isBarren := func(addr string) bool { _, barren := state.barren[addr]; return barren }
	carriers := n.carrierAddrs()
	unreached := false
	if len(carriers) > 0 {
		fruitful := n.discoverAnonymousHosts(ctx, carriers)
		unreached = len(fruitful) > 0
		if n.reachesAnonymousHost() {
			state.idleWalks = 0
			state.rediscover = now.Add(anonymousRediscoverEvery)
			return
		}
		for id, addr := range carriers {
			if !fruitful[id] {
				state.barren[addr] = struct{}{}
				n.dropCarrier(id)
			}
		}
	}
	if len(n.carrierAddrs()) < anonymousMaxCarriers && n.dialNextSeed(ctx, state, now, seeds, isBarren) {
		return // look at the fresh carrier on the next tick
	}
	clear(state.barren)
	if unreached {
		// Not a fruitless walk: the room has hosts, just none reachable yet.
		state.nextLookup = now.Add(anonymousUnreachedRetry)
		return
	}
	state.nextLookup = now.Add(min(overlayTopicDiscoveryEvery<<state.idleWalks, anonymousWalkPauseMax))
	state.idleWalks = min(state.idleWalks+1, 8)
}

// discoverAnonymousHosts asks each carrier for the room's host records,
// trusts the providers whose record verifies under the host key, and reaches
// those not yet connected through the cores their records name. Nothing from
// an unverified record is ever dialed. It reports the carriers that held at
// least one verified record.
func (n *Node) discoverAnonymousHosts(ctx context.Context, carriers map[string]string) map[string]bool {
	key := n.anon.lookupKey
	fruitful := make(map[string]bool, len(carriers))
	hosts := make(map[string]reachabilityHint)
	for id := range carriers {
		contact, ok := overlay.IDFromHex(id)
		if !ok {
			continue
		}
		reply, err := n.overlayQuery(ctx, overlay.Contact{ID: contact}, gossip.Envelope{
			Type: gossip.TypeOverlayFindValue, OverlayKey: append([]byte(nil), key[:]...),
		})
		if err != nil {
			continue
		}
		for _, provider := range reply.OverlayProviders {
			if len(provider.Peer) != overlay.IDLen {
				continue
			}
			providerID := hex.EncodeToString(provider.Peer)
			hint, ok := decodeHint(provider.Payload)
			if !ok || providerID == n.localPeerID() || !verifyHostRecord(n.anon.hostPublic, key, providerID, hint, time.Now()) {
				continue
			}
			fruitful[id] = true
			hosts[providerID] = hint
		}
	}
	// In parallel: a stopped host's record outlives it, and its relay attempt
	// runs to the handshake timeout, which must not hold up its replacement.
	var reaching sync.WaitGroup
	for providerID, hint := range hosts {
		n.anon.trustHost(providerID, hint.Attachments)
		if n.peerByID(providerID) == nil {
			reaching.Go(func() { n.reachPeerViaHint(ctx, providerID, hint) })
		}
	}
	reaching.Wait()
	return fruitful
}

// reachesAnonymousHost reports whether a guest holds a session to any host.
func (n *Node) reachesAnonymousHost() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for id, peer := range n.peers {
		if peer != nil && peer.relayed && n.anon.isHost(id) {
			return true
		}
	}
	return false
}

// dropCarrier closes a guest's session to a core that turned out useless.
func (n *Node) dropCarrier(peerID string) {
	peer := n.peerByID(peerID)
	if peer == nil || peer.relayed || peer.session == nil {
		return
	}
	n.removePeer(peerID, peer.session)
	_ = peer.session.Close()
}
