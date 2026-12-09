package mesh

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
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
		serving  func(*Node)
		held     []string
		anchor   bool
		from     string
		admitted bool
	}{
		{name: "full subnet", held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "203.0.113.3:4001"},
		{name: "other subnet", held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "198.51.100.1:4001", admitted: true},
		{name: "relay node", relay: true, held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "203.0.113.3:4001", admitted: true},
		{name: "supernode", serving: func(n *Node) { n.supernodeActive = true }, held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "203.0.113.3:4001", admitted: true},
		{name: "publicly reachable", serving: func(n *Node) { n.natProfile.Store(nat.Profile{PublicReachable: true}) }, held: []string{"203.0.113.1:4001", "203.0.113.2:4001"}, from: "203.0.113.3:4001", admitted: true},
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
			if tc.serving != nil {
				tc.serving(node)
			}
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

// An inbound session from a peer this node is reaching for itself is
// admitted past the limit, as its own dial would be: the peer's dial won
// the race.
func TestInboundFromAPeerThisNodeIsReachingForPassesTheSubnetLimit(t *testing.T) {
	node, err := NewNode("subnet-intent", nil, isolatedTestConfig("subnet-intent-"+t.Name()))
	if err != nil {
		t.Fatal(err)
	}
	node.started = true
	for i, addr := range []string{"203.0.113.1:4001", "203.0.113.2:4001"} {
		id := fmt.Sprintf("held-%d", i)
		node.peers[id] = &peerConn{id: id, addr: addr, session: newRecordedSession(t).session}
	}
	remote := [32]byte{7}
	peerID := hex.EncodeToString(remote[:])
	reached := make(chan bool, 1)
	go func() { reached <- node.tryDirectConnect(peerID, 5*time.Second) }()
	for waiting := false; !waiting; {
		node.mu.RLock()
		waiting = node.directWaits[peerID] != nil
		node.mu.RUnlock()
		runtime.Gosched()
	}

	if !inboundAt(t, node, 7, "203.0.113.3:4001") {
		t.Fatal("the inbound session of a peer this node is reaching for was refused")
	}
	if !<-reached {
		t.Fatal("the direct connect did not see the admitted session")
	}
	if inboundAt(t, node, 8, "203.0.113.4:4001") {
		t.Fatal("an unsolicited inbound session past the limit was admitted")
	}
}

// A datagram session past the limit is refused before the node answers it:
// a datagram carrier cannot signal the refusal, so the dialer would take the
// answer as a live peer and register a session nobody reads.
func TestADatagramSessionPastTheSubnetLimitIsRefusedUnanswered(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Trackers = nil
	node, err := NewNode("subnet-datagram", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	node.started = true
	for i, addr := range []string{"203.0.113.1:4001", "203.0.113.2:4001"} {
		id := fmt.Sprintf("held-%d", i)
		node.peers[id] = &peerConn{id: id, addr: addr, session: newRecordedSession(t).session}
	}
	remote := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("203.0.113.3:4001"))
	session := newRecordedSessionAt(t, [32]byte{7}, [32]byte{7}, remote)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	if err := node.confirmAndRegisterUDPPeer(ctx, session.session, false, originInboundUDP); err == nil {
		t.Fatal("a datagram session past the subnet limit registered")
	}
	if writes := session.writeCount(); writes != 0 {
		t.Fatalf("the node answered a session it refuses with %d packets", writes)
	}
}

// subnetRelays is a node whose directory holds a target and consenting
// relays at the given addresses, in order, named relay-0, relay-1, ...
func subnetRelays(t *testing.T, addrs ...string) (*Node, []string) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Trackers = nil
	node, err := NewNode("subnet-routes", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	key := node.onion.key.Public()
	node.learnOnionAdvert(onionAdvert{OnionAdvert: gossip.OnionAdvert{Key: key}, peerID: "target", issued: 1})
	ids := make([]string, len(addrs))
	for i, addr := range addrs {
		ids[i] = fmt.Sprintf("relay-%d", i)
		node.learnOnionAdvert(onionAdvert{OnionAdvert: gossip.OnionAdvert{Key: key, Relay: true}, peerID: ids[i], issued: 1})
		node.knownPeers[ids[i]] = knownPeer{id: ids[i], addr: addr}
	}
	return node, ids
}

// shareASubnet reports whether two of relays are relay-0 and relay-1, the
// two the fixture puts in one subnet.
func shareASubnet(relays []string) bool {
	return slices.Contains(relays, "relay-0") && slices.Contains(relays, "relay-1")
}

// An onion route never holds two relays of one subnet, picked or named,
// to a node or between rendezvous; with too few subnets it fails.
func TestOnionRouteNeverHoldsTwoRelaysOfOneSubnet(t *testing.T) {
	node, ids := subnetRelays(t, "203.0.113.1:4001", "203.0.113.2:4001", "198.51.100.1:4001", "192.0.2.1:4001")
	for range 50 {
		route, err := node.buildOnionRoute("target", OnionRouteOptions{Hops: 3})
		if err != nil {
			t.Fatalf("a route over three subnets failed: %v", err)
		}
		if shareASubnet(route.relays) {
			t.Fatalf("route %v holds two relays of one subnet", route.relays)
		}
	}
	if _, err := node.buildOnionRoute("target", OnionRouteOptions{Relays: ids[:2]}); !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("named relays of one subnet returned %v", err)
	}

	local, err := newOnionRendezvous(ids[0])
	if err != nil {
		t.Fatal(err)
	}
	remote := rendezvousAddress{mailbox: "mailbox", relay: ids[1], key: node.onion.key.Public()}
	if _, err := node.buildRendezvousRoute(local, remote, OnionRouteOptions{}); !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("rendezvous ends of one subnet returned %v", err)
	}
	remote.relay = ids[2]
	for range 50 {
		route, err := node.buildRendezvousRoute(local, remote, OnionRouteOptions{Hops: 3})
		if err != nil {
			t.Fatalf("a rendezvous route over three subnets failed: %v", err)
		}
		if shareASubnet(route.relays) {
			t.Fatalf("rendezvous route %v holds two relays of one subnet", route.relays)
		}
		if waits := node.rendezvousRelays(&local.address, false, nil); slices.Contains(waits, ids[1]) {
			t.Fatalf("a rendezvous may wait at %s, in the subnet of the other end's relay: %v", ids[1], waits)
		}
	}

	sparse, _ := subnetRelays(t, "203.0.113.1:4001", "203.0.113.2:4001", "198.51.100.1:4001")
	if _, err := sparse.buildOnionRoute("target", OnionRouteOptions{Hops: 3}); !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("three relays over two subnets made a three-relay route: %v", err)
	}
}

// Relays on loopback or a LAN, as in local rigs, share no subnet.
func TestOnionRouteTakesRelaysOfOneLAN(t *testing.T) {
	node, _ := subnetRelays(t, "192.168.1.10:4001", "192.168.1.11:4001", "127.0.0.1:4001")
	if _, err := node.buildOnionRoute("target", OnionRouteOptions{Hops: 3}); err != nil {
		t.Fatalf("relays of one LAN made no route: %v", err)
	}
}
