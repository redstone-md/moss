package mesh

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
)

// anchorClient is a fresh node that pins issuer's authority and has met
// its neighbour goal through one plain neighbour of its own. The neighbour
// never meets an anchor, so like a foreign node it passes on no onion
// advert. The anchors and decoy are only addresses discovery handed it.
func anchorClient(t *testing.T, o *onionNet, issuer *fastIssuer, candidates ...*Node) *Node {
	t.Helper()
	neighbour := o.start(onionNodeSpec{})
	client := o.start(onionNodeSpec{goal: 1, links: []*Node{neighbour}, authority: issuer.pin()})
	waitForConnectedPeer(t, client, onionID(neighbour), 10*time.Second)
	client.mu.RLock()
	budget := client.discoveryDialBudgetLocked()
	client.mu.RUnlock()
	if budget != 0 {
		t.Fatalf("the client has not met its neighbour goal: budget=%d", budget)
	}
	if relays := client.onion.directory.snapshot().relays(func(string, onionAdvert) bool { return false }); len(relays) != 0 {
		t.Fatalf("the client's neighbour passed on relay adverts: %v", relays)
	}
	for _, candidate := range candidates {
		injectKnownPeer(client, onionID(candidate), candidate.ListenPort())
	}
	return client
}

// waitForAnchors blocks until node holds a direct session with every one of
// anchors and its mesh info counts them, on discovery's own dial cadence.
func waitForAnchors(t *testing.T, node *Node, anchors ...*Node) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var info struct {
			Anchors int `json:"anchor_peer_count"`
		}
		_ = json.Unmarshal([]byte(node.MeshInfoJSON()), &info)
		held := info.Anchors == len(anchors)
		for _, anchor := range anchors {
			held = held && node.directPeerConnected(onionID(anchor))
		}
		if held {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the client never held sessions with both anchors; info=%s", node.MeshInfoJSON())
}

func TestFreshClientsReachTwoAnchorsAndCallThroughThem(t *testing.T) {
	issuer := newFastIssuer(t)
	o := newOnionNet(t)
	first := o.start(issuer.relaySpec(t, issuer.certified))
	second := o.start(issuer.relaySpec(t, issuer.certified, first))
	decoy := o.start(onionNodeSpec{})
	caller := anchorClient(t, o, issuer, decoy, first, second)
	callee := anchorClient(t, o, issuer, decoy, first, second)

	waitForAnchors(t, caller, first, second)
	waitForAnchors(t, callee, first, second)
	toCallee, toCaller := sinkPackets(callee), sinkPackets(caller)
	r := rendezvousNet{caller: caller, callee: callee}
	callerAddress, calleeAddress := r.call(t, 2, false)
	if err := caller.SendOnion(mailboxOf(t, calleeAddress), []byte("ring")); err != nil {
		t.Fatalf("caller SendOnion: %v", err)
	}
	if err := callee.SendOnion(mailboxOf(t, callerAddress), []byte("pick up")); err != nil {
		t.Fatalf("callee SendOnion: %v", err)
	}
	toCallee.waitFor(t, 1)
	toCaller.waitFor(t, 1)
}

// anchorBudgetFixture is discoveryBudgetFixture on a node that pins a fast
// relay authority, none of whose neighbours is an anchor yet.
func anchorBudgetFixture(t *testing.T) *Node {
	t.Helper()
	cfg := DefaultConfig()
	cfg.OnionFastAuthority = newFastIssuer(t).pin()
	return discoveryBudgetFixtureWith(t, cfg)
}

// certifyAnchor puts a certified consenting relay advert for peerID in
// node's onion directory.
func certifyAnchor(node *Node, peerID string) {
	node.onion.directory.learn(onionAdvert{
		OnionAdvert: gossip.OnionAdvert{Relay: true},
		peerID:      peerID,
		issued:      1,
		fastUntil:   time.Now().Add(time.Hour),
	})
}

func TestTwoAnchorsLeaveDiscoveryAtItsGoal(t *testing.T) {
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		t.Run(path, func(t *testing.T) {
			node := anchorBudgetFixture(t)
			certifyAnchor(node, "ambient-0")
			certifyAnchor(node, "ambient-1")
			if got := automaticDiscoveryCount(node, path); got != 0 {
				t.Fatalf("a node with two anchors grew past its goal by %d dials", got)
			}
		})
	}
}

func TestAKnownAnchorIsDialedPastTheGoal(t *testing.T) {
	node := anchorBudgetFixture(t)
	node.knownPeers["plain"] = knownPeer{id: "plain", addr: "203.0.113.248:4001", verified: true, lastSeen: time.Now()}
	certifyAnchor(node, "candidate")
	if got := len(node.kickTargets([]string{"203.0.113.247:4001"})); got != 0 {
		t.Fatalf("a tracker kick explored %d unknown addresses while an anchor is known", got)
	}
	targets := node.discoveredPeerTargets()
	if len(targets) != 1 || targets[0].peerID != "candidate" {
		t.Fatalf("the anchor deficit did not dial exactly the known anchor: %v", targets)
	}
}

func TestWithoutAKnownAnchorDiscoveryExploresOneUnheldPeer(t *testing.T) {
	node := anchorBudgetFixture(t)
	const heldAddr = "203.0.113.248:4001"
	node.knownPeers["held"] = knownPeer{id: "held", addr: heldAddr, verified: true, lastSeen: time.Now()}
	node.knownPeers["fresh"] = knownPeer{id: "fresh", addr: "203.0.113.249:4001", verified: true}
	node.mu.Lock()
	node.noteSessionForAnchorsLocked("held", heldAddr)
	node.mu.Unlock()

	targets := node.discoveredPeerTargets()
	if len(targets) != 1 || targets[0].peerID == "held" {
		t.Fatalf("exploration did not dial exactly one peer it never held: %v", targets)
	}
	node.anchorExploredAt = time.Time{}
	kicked := node.kickTargets([]string{heldAddr, "203.0.113.247:4001"})
	if len(kicked) != 1 || kicked[0] != "203.0.113.247:4001" {
		t.Fatalf("a tracker kick did not explore exactly the address it never held: %v", kicked)
	}
	node.anchorExploredAt = time.Time{}
	const freshSeed = "203.0.113.251:4001"
	node.trackerSeeds[heldAddr] = time.Now()
	node.trackerSeeds[freshSeed] = time.Now()
	if seeds := node.bootstrapSeedTargets(); len(seeds) != 1 || seeds[0] != freshSeed {
		t.Fatalf("the seed pass did not explore exactly the seed it never held: %v", seeds)
	}
}

func TestAnchorExplorationKeepsAStaticSeedsHostSlot(t *testing.T) {
	node := anchorBudgetFixture(t)
	node.config.StaticPeers = []string{discoveryCandidateAddr}
	node.trackerSeeds["203.0.113.250:4000"] = time.Now()
	if targets := node.bootstrapSeedTargets(); len(targets) != 1 || targets[0] != discoveryCandidateAddr {
		t.Fatalf("exploration displaced the configured static seed: %v", targets)
	}
}

func TestAnchorExplorationStopsEightSessionsPastTheGoal(t *testing.T) {
	node := anchorBudgetFixture(t)
	for i := range 8 {
		id := fmt.Sprintf("explored-%d", i)
		node.peers[id] = &peerConn{id: id, addr: fmt.Sprintf("192.0.2.%d:4001", i+1), outbound: true}
	}
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		if got := automaticDiscoveryCount(node, path); got != 0 {
			t.Fatalf("%s explored %d more peers eight sessions past the goal", path, got)
		}
	}
	delete(node.peers, "explored-0")
	if targets := node.discoveredPeerTargets(); len(targets) != 1 {
		t.Fatalf("exploration did not resume below the cap: %v", targets)
	}
}
