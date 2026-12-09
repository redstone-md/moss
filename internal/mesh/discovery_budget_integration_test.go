package mesh

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
)

func startDiscoveryBudgetNode(t *testing.T) *Node {
	t.Helper()
	cfg := isolatedTestConfig(t.Name())
	cfg.GossipSub.D, cfg.GossipSub.DLo, cfg.GossipSub.DHigh, cfg.GossipSub.DOut = 1, 1, 1, 1
	cfg.Security.HandshakeTimeoutSec = 1
	node, err := NewNode("discovery-budget-contact", nil, withFixtureListenPort(cfg))
	if err != nil {
		t.Fatal(err)
	}
	if code := node.Start(); code != MOSS_OK {
		t.Fatalf("Start: %d", code)
	}
	t.Cleanup(func() { node.Stop() })
	return node
}

func TestExplicitContactAndDeliveryBeyondDiscoveryGoal(t *testing.T) {
	caller, neighbor, target := startDiscoveryBudgetNode(t), startDiscoveryBudgetNode(t), startDiscoveryBudgetNode(t)
	// Manual Connect also bypasses the automatic goal.
	if code := caller.Connect(nodeAddr(neighbor)); code != MOSS_OK {
		t.Fatalf("manual neighbor connect: %d", code)
	}
	waitForConnectedPeer(t, caller, neighbor.localPeerID(), 5*time.Second)
	caller.mu.RLock()
	budget := caller.discoveryDialBudgetLocked()
	caller.mu.RUnlock()
	if budget != 0 {
		t.Fatalf("fixture has not filled the automatic goal: budget=%d", budget)
	}
	if code := caller.ConnectToPeer(target.localPeerID()); code != MOSS_OK {
		t.Fatalf("register absent contact: %d", code)
	}
	time.Sleep(100 * time.Millisecond)
	injectKnownPeer(caller, target.localPeerID(), target.ListenPort())
	waitForConnectedPeer(t, caller, target.localPeerID(), 8*time.Second)
	assertRelayMessages(t, caller, target)
}

func TestInboundAndManualContactBeyondDiscoveryGoal(t *testing.T) {
	caller, neighbor, target := startDiscoveryBudgetNode(t), startDiscoveryBudgetNode(t), startDiscoveryBudgetNode(t)
	for _, peer := range []*Node{neighbor, target} {
		if code := peer.Connect(nodeAddr(caller)); code != MOSS_OK {
			t.Fatalf("manual contact connect: %d", code)
		}
		waitForConnectedPeer(t, caller, peer.localPeerID(), 5*time.Second)
	}
	assertRelayMessages(t, caller, target)
}

func TestAutomaticRelayFallbackRespectsDiscoveryGoal(t *testing.T) {
	for _, goal := range []int{1, 2} {
		t.Run(fmt.Sprint(goal), func(t *testing.T) {
			core := startCappedOverlayNode(t, "automatic-relay-core")
			makeCore(core)
			cfg := overlayTestConfig()
			cfg.GossipSub.D, cfg.GossipSub.DLo, cfg.GossipSub.DOut = 1, 1, 1
			cfg.GossipSub.DHigh = goal
			cfg.Security.HandshakeTimeoutSec = 1
			caller := startOverlayNodeWithConfig(t, "automatic-relay-caller", cfg, 1)
			target := startCappedOverlayNode(t, "automatic-relay-target", 1)
			attachLeaf(t, caller, core)
			attachLeaf(t, target, core)
			caller.handleEnvelope(caller.peerByID(core.localPeerID()), core.signSupernodeEnvelope(gossip.Envelope{
				Type: gossip.TypeSupernodeAnnounce, AdvertisedPeerID: core.localPeerID(), AdvertisedAddr: nodeAddr(core),
				AdvertisedNATType: string(nat.TypePublic), AdvertisedReachable: true, AdvertisedRelayCapable: true,
			}))
			// The occupied direct slot forces the real discovery dial through
			// its relay fallback, without stubbing transport or key admission.
			caller.dialKnownPeer(target.localPeerID(), nodeAddr(target))
			peer := caller.peerByID(target.localPeerID())
			if goal == 1 {
				if peer != nil {
					t.Fatal("automatic fallback grew past the neighbor goal")
				}
				// A real contact still gets its encrypted relay beyond the goal.
				if _, err := caller.OpenRelaySession(core.localPeerID(), target.localPeerID(), 2*time.Second); err != nil {
					t.Fatal(err)
				}
			} else if peer == nil || !peer.relayed {
				t.Fatal("automatic fallback below the neighbor goal stopped working")
			}
			assertRelayMessages(t, caller, target)
		})
	}
}

// A discovery dial still in flight when Waiting begins must not grow the mesh
// through its relay fallback.
func TestDiscoveryRelayFallbackStopsOnceWaitingBegins(t *testing.T) {
	core := startCappedOverlayNode(t, "waiting-relay-core")
	makeCore(core)
	cfg := overlayTestConfig()
	cfg.GossipSub.D, cfg.GossipSub.DLo, cfg.GossipSub.DOut = 1, 1, 1
	cfg.GossipSub.DHigh = 2
	cfg.Security.HandshakeTimeoutSec = 1
	caller := startOverlayNodeWithConfig(t, "waiting-relay-caller", cfg, 1)
	target := startCappedOverlayNode(t, "waiting-relay-target", 1)
	attachLeaf(t, caller, core)
	attachLeaf(t, target, core)
	caller.handleEnvelope(caller.peerByID(core.localPeerID()), core.signSupernodeEnvelope(gossip.Envelope{
		Type: gossip.TypeSupernodeAnnounce, AdvertisedPeerID: core.localPeerID(), AdvertisedAddr: nodeAddr(core),
		AdvertisedNATType: string(nat.TypePublic), AdvertisedReachable: true, AdvertisedRelayCapable: true,
	}))
	caller.activity.requested.Store(int32(ActivityWaiting))
	caller.dialKnownPeer(target.localPeerID(), nodeAddr(target))
	if caller.peerByID(target.localPeerID()) != nil {
		t.Fatal("a discovery dial added a relayed peer after Waiting began")
	}
}

// anchorClient is a fresh node that pins issuer's authority and has met
// its neighbor goal through one plain neighbor of its own. The neighbor
// never meets an anchor, so like a foreign node it passes on no onion
// advert. The anchors and decoys are only addresses discovery handed it,
// all at once, each later candidate ranking ahead of the ones before it.
func anchorClient(t *testing.T, o *onionNet, issuer *fastIssuer, candidates ...*Node) *Node {
	t.Helper()
	neighbor := o.start(onionNodeSpec{})
	client := o.start(onionNodeSpec{goal: 1, links: []*Node{neighbor}, authority: issuer.pin()})
	waitForConnectedPeer(t, client, onionID(neighbor), 10*time.Second)
	client.mu.RLock()
	budget := client.discoveryDialBudgetLocked()
	client.mu.RUnlock()
	if budget != 0 {
		t.Fatalf("the client has not met its neighbor goal: budget=%d", budget)
	}
	if relays := client.onion.directory.snapshot().relays(func(string, onionAdvert) bool { return false }); len(relays) != 0 {
		t.Fatalf("the client's neighbor passed on relay adverts: %v", relays)
	}
	now := time.Now()
	client.mu.Lock()
	for i, candidate := range candidates {
		client.knownPeers[onionID(candidate)] = loopbackKnownPeer(onionID(candidate), candidate.ListenPort(), now.Add(time.Duration(i)*time.Millisecond))
	}
	client.mu.Unlock()
	return client
}

// waitForAnchors blocks until node holds a direct session with every one of
// anchors and its mesh info counts them, on discovery's own dial cadence.
func waitForAnchors(t *testing.T, node *Node, within time.Duration, anchors ...*Node) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		var info struct {
			Anchors int `json:"anchor_peer_count"`
		}
		if err := json.Unmarshal([]byte(node.MeshInfoJSON()), &info); err != nil {
			t.Fatalf("mesh info: %v", err)
		}
		held := info.Anchors == len(anchors)
		for _, anchor := range anchors {
			held = held && node.directPeerConnected(onionID(anchor))
		}
		if held {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the client never held sessions with all %d anchors; info=%s", len(anchors), node.MeshInfoJSON())
}

func TestFreshClientsReachTwoAnchorsAndCallThroughThem(t *testing.T) {
	issuer := newFastIssuer(t)
	o := newOnionNet(t)
	first := o.start(issuer.relaySpec(t, issuer.certified))
	second := o.start(issuer.relaySpec(t, issuer.certified, first))
	decoy := o.start(onionNodeSpec{})
	caller := anchorClient(t, o, issuer, decoy, first, second)
	callee := anchorClient(t, o, issuer, decoy, first, second)

	waitForAnchors(t, caller, 30*time.Second, first, second)
	waitForAnchors(t, callee, 30*time.Second, first, second)
	toCallee, toCaller := sinkPackets(callee), sinkPackets(caller)
	r := rendezvousNet{caller: caller, callee: callee}
	callerAddress, calleeAddress := r.call(t, 2, false)
	if err := caller.SendOnion(addressOf(t, calleeAddress).mailbox, []byte("ring")); err != nil {
		t.Fatalf("caller SendOnion: %v", err)
	}
	if err := callee.SendOnion(addressOf(t, callerAddress).mailbox, []byte("pick up")); err != nil {
		t.Fatalf("callee SendOnion: %v", err)
	}
	toCallee.waitFor(t, 1)
	toCaller.waitFor(t, 1)
}

// Peers that accept an exploration dial and stay must not end the search:
// one more of them than exploration holds at once stands between the
// client and the only anchor.
func TestExplorationOutlastsPeersThatAcceptAndStay(t *testing.T) {
	issuer := newFastIssuer(t)
	o := newOnionNet(t)
	candidates := []*Node{o.start(issuer.relaySpec(t, issuer.certified))}
	// Learned with the anchor but after it, the decoys rank ahead of it.
	for range probeLimit + 1 {
		candidates = append(candidates, o.start(onionNodeSpec{}))
	}
	client := anchorClient(t, o, issuer, candidates...)
	waitForAnchors(t, client, 90*time.Second, candidates[0])
}
