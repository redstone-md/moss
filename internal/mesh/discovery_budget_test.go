package mesh

import (
	"crypto/ed25519"
	"encoding/base64"
	"fmt"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
)

const discoveryCandidateAddr = "203.0.113.250:4001"

// discoveryBudgetFixture is a node at its neighbor goal with every repair
// quota met, and one dialable candidate known by id and as a tracker seed.
func discoveryBudgetFixture(t *testing.T) *Node {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Trackers = nil
	cfg.OnionFastAuthority = base64.StdEncoding.EncodeToString(newFastAuthority(t).Public().(ed25519.PublicKey))
	node, err := NewNode("discovery-budget", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < cfg.GossipSub.DHigh; i++ {
		id := fmt.Sprintf("ambient-%d", i)
		node.peers[id] = &peerConn{id: id, addr: fmt.Sprintf("198.51.100.%d:4001", i+1), outbound: true}
		node.knownPeers[id] = knownPeer{id: id, relayCapable: i < relayQuota.want}
		if i < anchorQuota.want {
			certifyAnchor(node, id)
		}
	}
	node.knownPeers["candidate"] = knownPeer{id: "candidate", addr: discoveryCandidateAddr, verified: true}
	node.trackerSeeds[discoveryCandidateAddr] = time.Now()
	return node
}

// anchorDeficitFixture is discoveryBudgetFixture with no anchor among its
// neighbors.
func anchorDeficitFixture(t *testing.T) *Node {
	t.Helper()
	node := discoveryBudgetFixture(t)
	node.onion.directory = newOnionDirectory()
	return node
}

// certifyAnchor puts a certified consenting relay advert for peerID in
// node's onion directory.
func certifyAnchor(node *Node, peerID string) {
	node.learnOnionAdvert(onionAdvert{
		OnionAdvert: gossip.OnionAdvert{Relay: true},
		peerID:      peerID,
		issued:      1,
		fastUntil:   time.Now().Add(time.Hour),
	})
}

func automaticDiscoveryCount(node *Node, path string) int {
	switch path {
	case "known":
		return len(node.discoveredPeerTargets())
	case "tracker_kick":
		return len(node.kickTargets([]string{discoveryCandidateAddr}))
	default:
		return len(node.bootstrapSeedTargets())
	}
}

func TestAutomaticDiscoveryStopsAtSoftGoalAndRefills(t *testing.T) {
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		t.Run(path, func(t *testing.T) {
			node := discoveryBudgetFixture(t)
			if got := automaticDiscoveryCount(node, path); got != 0 {
				t.Fatalf("selected %d extra dials at the discovery goal; hard limit=%d", got, node.config.MaxPeers)
			}
			delete(node.peers, "ambient-5")
			if got := automaticDiscoveryCount(node, path); got != 1 {
				t.Fatalf("lost neighbor was not replaced: selected %d dials", got)
			}
		})
	}
}

func TestAutomaticDiscoveryKeepsOutboundFloor(t *testing.T) {
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		t.Run(path, func(t *testing.T) {
			node := discoveryBudgetFixture(t)
			for _, peer := range node.peers {
				peer.outbound = false
			}
			if got := automaticDiscoveryCount(node, path); got != 1 {
				t.Fatalf("inbound peers prevented an outbound dial: %d", got)
			}
		})
	}
}

func TestDiscoveryRelayRepairDoesNotDialExtraPlainPeers(t *testing.T) {
	node := discoveryBudgetFixture(t)
	for id, info := range node.knownPeers {
		info.relayCapable = false
		node.knownPeers[id] = info
	}
	if targets := node.discoveredPeerTargets(); len(targets) != 0 {
		t.Fatalf("relay deficit admitted plain neighbors: %v", targets)
	}
	node.knownPeers["relay"] = knownPeer{id: "relay", addr: "203.0.113.249:4001", verified: true, relayCapable: true}
	targets := node.discoveredPeerTargets()
	if len(targets) != 1 || targets[0].peerID != "relay" {
		t.Fatalf("relay deficit did not select only the capable candidate: %v", targets)
	}
}

func TestDiscoveryRepairsRelayDeficitDespitePublicGlare(t *testing.T) {
	node := discoveryBudgetFixture(t)
	node.natProfile.Store(nat.Profile{PublicReachable: true})
	for id, info := range node.knownPeers {
		info.relayCapable = false
		node.knownPeers[id] = info
	}
	const relayID = "0000000000000000000000000000000000000000000000000000000000000000"
	node.knownPeers[relayID] = knownPeer{
		id: relayID, addr: "203.0.113.249:4001", verified: true,
		relayCapable: true, publicReachable: true,
	}
	targets := node.discoveredPeerTargets()
	if len(targets) != 1 || targets[0].peerID != relayID {
		t.Fatalf("public glare prevented relay repair at the working goal: %v", targets)
	}
}

func TestStaticSeedsBypassDiscoveryGoal(t *testing.T) {
	node := discoveryBudgetFixture(t)
	node.config.StaticPeers = []string{discoveryCandidateAddr}
	// An earlier tracker port on the same host must not hide the static seed.
	node.trackerSeeds["203.0.113.250:4000"] = time.Now()
	if targets := node.bootstrapSeedTargets(); len(targets) != 1 || targets[0] != discoveryCandidateAddr {
		t.Fatalf("configured static seed was skipped: %v", targets)
	}
}

func TestRelayedNeighborsCountTowardDiscoveryGoal(t *testing.T) {
	node := discoveryBudgetFixture(t)
	node.peers["ambient-5"].relayed = true
	if targets := node.discoveredPeerTargets(); len(targets) != 0 {
		t.Fatalf("relayed neighbor triggered unnecessary background growth: %v", targets)
	}
}

func TestDiscoveryNeverExceedsRemainingHardCapacity(t *testing.T) {
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		t.Run(path, func(t *testing.T) {
			node := discoveryBudgetFixture(t)
			node.config.MaxPeers = len(node.peers)
			node.config.StaticPeers = []string{discoveryCandidateAddr}
			for _, peer := range node.peers {
				peer.outbound = false
			}
			if got := automaticDiscoveryCount(node, path); got != 0 {
				t.Fatalf("selected %d dials at hard capacity", got)
			}
		})
	}
}

func TestDiscoveryClampsBatchToOneRemainingHardSlot(t *testing.T) {
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		t.Run(path, func(t *testing.T) {
			node := discoveryBudgetFixture(t)
			node.config.MaxPeers = len(node.peers) + 1
			for _, peer := range node.peers {
				peer.outbound = false
			}
			addresses := []string{discoveryCandidateAddr, "203.0.113.248:4001", "203.0.113.249:4001"}
			for i, addr := range addresses {
				id := fmt.Sprintf("candidate-%d", i)
				node.knownPeers[id] = knownPeer{id: id, addr: addr, verified: true}
				node.trackerSeeds[addr] = time.Now()
			}
			count := 0
			switch path {
			case "known":
				count = len(node.discoveredPeerTargets())
			case "tracker_kick":
				count = len(node.kickTargets(addresses))
			default:
				count = len(node.bootstrapSeedTargets())
			}
			if count != 1 {
				t.Fatalf("one remaining hard slot selected %d dials", count)
			}
		})
	}
}

func TestAKnownAnchorIsDialedPastTheGoal(t *testing.T) {
	node := anchorDeficitFixture(t)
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

func TestWithoutAKnownAnchorEachPassProbesOneUncontactedPeer(t *testing.T) {
	node := anchorDeficitFixture(t)
	const heldAddr = "203.0.113.248:4001"
	node.knownPeers["held"] = knownPeer{id: "held", addr: heldAddr, verified: true, lastSeen: time.Now()}
	node.knownPeers["fresh"] = knownPeer{id: "fresh", addr: "203.0.113.249:4001", verified: true}
	node.mu.Lock()
	node.noteContactLocked("held", heldAddr, true)
	node.mu.Unlock()
	nextPass := func() {
		node.probedAt = time.Time{}
		clear(node.peerDials)
		clear(node.hostDials)
		clear(node.bootstrapDials)
	}

	first := node.discoveredPeerTargets()
	if len(first) != 1 || first[0].peerID == "held" {
		t.Fatalf("the pass did not probe exactly one peer it never contacted: %v", first)
	}
	// The probe never answered; it is still not tried again.
	nextPass()
	if second := node.discoveredPeerTargets(); len(second) != 1 || second[0].peerID == first[0].peerID || second[0].peerID == "held" {
		t.Fatalf("the next pass did not probe the one peer left: %v after %v", second, first)
	}
	nextPass()
	const kickAddr = "203.0.113.247:4001"
	if kicked := node.kickTargets([]string{heldAddr, kickAddr}); len(kicked) != 1 || kicked[0] != kickAddr {
		t.Fatalf("a tracker kick did not probe exactly the address it never contacted: %v", kicked)
	}
	nextPass()
	if kicked := node.kickTargets([]string{kickAddr}); len(kicked) != 0 {
		t.Fatalf("a tracker kick probed an address it dialed before: %v", kicked)
	}
	nextPass()
	const freshSeed = "203.0.113.251:4001"
	node.trackerSeeds[heldAddr] = time.Now()
	node.trackerSeeds[freshSeed] = time.Now()
	delete(node.trackerSeeds, discoveryCandidateAddr)
	if seeds := node.bootstrapSeedTargets(); len(seeds) != 1 || seeds[0] != freshSeed {
		t.Fatalf("the seed pass did not probe exactly the seed it never contacted: %v", seeds)
	}
}

// Repairs that fill a pass's batch leave no room for a probe: the probe
// candidate is not spent, and a later pass with room probes it.
func TestRepairsFillingTheBatchLeaveTheProbeForALaterPass(t *testing.T) {
	node := anchorDeficitFixture(t)
	for id, info := range node.knownPeers {
		info.relayCapable = false
		node.knownPeers[id] = info
	}
	relays := []string{"relay-0", "relay-1"}
	for i, id := range relays {
		node.knownPeers[id] = knownPeer{id: id, addr: fmt.Sprintf("203.0.113.%d:4001", 240+i), verified: true, relayCapable: true}
	}

	first := node.discoveredPeerTargets()
	if len(first) != len(relays) || first[0].peerID == "candidate" || first[1].peerID == "candidate" {
		t.Fatalf("the relay repairs did not fill the batch: %v", first)
	}
	for _, id := range relays {
		node.peers[id] = &peerConn{id: id, addr: node.knownPeers[id].addr, outbound: true}
	}
	node.probedAt = time.Time{}
	if second := node.discoveredPeerTargets(); len(second) != 1 || second[0].peerID != "candidate" {
		t.Fatalf("the pass after the repairs did not probe the candidate they crowded out: %v", second)
	}
}

func TestExplorationHoldsAtMostEightProbes(t *testing.T) {
	node := anchorDeficitFixture(t)
	for i := range probeLimit {
		id := fmt.Sprintf("probe-%d", i)
		node.peers[id] = &peerConn{id: id, addr: fmt.Sprintf("192.0.2.%d:4001", i+1), outbound: true, probe: true}
	}
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		if got := automaticDiscoveryCount(node, path); got != 0 {
			t.Fatalf("%s probed %d more peers with eight probes open", path, got)
		}
	}
	node.peers["probe-0"].probe = false
	if targets := node.discoveredPeerTargets(); len(targets) != 1 {
		t.Fatalf("exploration did not resume below eight probes: %v", targets)
	}
}

func TestWithoutAnAuthorityDiscoveryNeitherRepairsAnchorsNorProbes(t *testing.T) {
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		t.Run(path, func(t *testing.T) {
			node := anchorDeficitFixture(t)
			node.onion.fastAuthority = nil
			if got := automaticDiscoveryCount(node, path); got != 0 {
				t.Fatalf("a node that pins no authority dialed %d peers past its goal", got)
			}
		})
	}
}

// A flood of fresh adverts must not push the anchors a node holds sessions
// with out of its directory.
func TestAFullDirectoryKeepsTheAdvertsOfHeldPeers(t *testing.T) {
	node := discoveryBudgetFixture(t)
	for i := range onionDirectoryLimit {
		node.learnOnionAdvert(onionAdvert{peerID: fmt.Sprintf("flood-%d", i), issued: 1})
	}
	node.mu.RLock()
	held := node.heldLocked(anchorQuota)
	node.mu.RUnlock()
	if held != anchorQuota.want {
		t.Fatalf("the flood left %d of the %d anchors held", held, anchorQuota.want)
	}
}
