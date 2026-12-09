package mesh

import (
	"crypto/ed25519"
	"encoding/base64"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"
)

// Three candidates share 203.0.113.0/24; the fourth, ranked last, is the
// only one of 198.51.100.0/24.
var (
	crowdedSubnetAddrs = []string{"203.0.113.1:4001", "203.0.113.2:4001", "203.0.113.3:4001"}
	loneSubnetAddr     = "198.51.100.1:4001"
)

// subnetDialFixture is a node with no neighbors that may start three dials a
// pass, knowing the four candidates by id and as tracker seeds.
func subnetDialFixture(t *testing.T) *Node {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Trackers = nil
	cfg.GossipSub.DOut = 3
	node, err := NewNode("subnet-dials", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i, addr := range append(slices.Clone(crowdedSubnetAddrs), loneSubnetAddr) {
		id := fmt.Sprintf("candidate-%d", i)
		node.knownPeers[id] = knownPeer{id: id, addr: addr, verified: true, lastSeen: now.Add(-time.Duration(i) * time.Second)}
		node.trackerSeeds[addr] = now
	}
	return node
}

// dialPass runs one automatic dial pass of path and returns the addresses
// it chose.
func dialPass(node *Node, path string) []string {
	switch path {
	case "known":
		var addrs []string
		for _, target := range node.discoveredPeerTargets() {
			addrs = append(addrs, target.addr)
		}
		return addrs
	case "tracker_kick":
		return node.kickTargets(append(slices.Clone(crowdedSubnetAddrs), loneSubnetAddr))
	default:
		return node.bootstrapSeedTargets()
	}
}

func inSubnet(addrs []string, prefix string) int {
	subnet := netip.MustParsePrefix(prefix)
	count := 0
	for _, addr := range addrs {
		if subnet.Contains(netip.MustParseAddrPort(addr).Addr()) {
			count++
		}
	}
	return count
}

// Every automatic dial path dials at most the subnet limit from one subnet,
// counting the dials of an earlier pass still in flight, and always dials
// the candidate of another subnet.
func TestDiscoveryDialsAtMostTheSubnetLimitFromOneSubnet(t *testing.T) {
	for _, path := range []string{"known", "tracker_kick", "tracker_seed"} {
		t.Run(path, func(t *testing.T) {
			node := subnetDialFixture(t)
			first := dialPass(node, path)
			if got := inSubnet(first, "203.0.113.0/24"); got != 2 {
				t.Fatalf("one pass dialed %d of the crowded subnet, want 2: %v", got, first)
			}
			if !slices.Contains(first, loneSubnetAddr) {
				t.Fatalf("the candidate of another subnet was not dialed: %v", first)
			}
			if again := dialPass(node, path); inSubnet(again, "203.0.113.0/24") != 0 {
				t.Fatalf("a second pass dialed more of the crowded subnet while the first pass's dials burn: %v", again)
			}
		})
	}
}

// inboundAt registers an inbound session from a fresh peer at addr.
func inboundAt(t *testing.T, node *Node, seed byte, addr string) bool {
	t.Helper()
	remote := net.TCPAddrFromAddrPort(netip.MustParseAddrPort(addr))
	session := newRecordedSessionAt(t, [32]byte{seed}, [32]byte{seed}, remote)
	return node.registerPeerFrom(session.session, false, originInboundTCP)
}

// A node that serves no one refuses an inbound session from a subnet that
// already holds the limit; existing sessions stay. Other subnets, private
// addresses, anchors and nodes that relay for others are not limited.
func TestInboundBeyondTheSubnetLimitIsRefused(t *testing.T) {
	cases := []struct {
		name     string
		relay    bool
		held     []string
		anchor   bool
		from     string
		admitted bool
	}{
		{name: "full subnet", held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "203.0.113.3:4001"},
		{name: "other subnet", held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "198.51.100.1:4001", admitted: true},
		{name: "relay node", relay: true, held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "203.0.113.3:4001", admitted: true},
		{name: "lan", held: []string{"192.168.1.10:4001", "192.168.1.11:4001"}, from: "192.168.1.12:4001", admitted: true},
		{name: "anchor held", held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, anchor: true, from: "203.0.113.3:4001", admitted: true},
		{name: "ipv6 /48", held: []string{"[2001:db8:1:1::1]:4001", "[2001:db8:1:2::1]:4001"}, from: "[2001:db8:1:3::1]:4001"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Trackers = nil
			cfg.OnionRelay.Enabled = tc.relay
			cfg.OnionFastAuthority = base64.StdEncoding.EncodeToString(newFastAuthority(t).Public().(ed25519.PublicKey))
			node, err := NewNode("subnet-inbound", nil, cfg)
			if err != nil {
				t.Fatal(err)
			}
			node.started = true
			for i, addr := range tc.held {
				id := fmt.Sprintf("held-%d", i)
				node.peers[id] = &peerConn{id: id, addr: addr, session: newRecordedSession(t).session}
			}
			if tc.anchor {
				certifyAnchor(node, "held-0")
			}
			if got := inboundAt(t, node, 7, tc.from); got != tc.admitted {
				t.Fatalf("inbound from %s admitted=%v, want %v", tc.from, got, tc.admitted)
			}
			if len(node.peers) < len(tc.held) {
				t.Fatalf("an existing session was torn down: %d of %d left", len(node.peers), len(tc.held))
			}
		})
	}
}
