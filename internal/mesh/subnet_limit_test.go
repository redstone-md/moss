package mesh

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/nat"
)

// Three candidates share 203.0.113.0/24; the fourth, ranked last, is the
// only one of 198.51.100.0/24.
var (
	crowdedSubnetAddrs = []string{"203.0.113.1:4001", "203.0.113.2:4001", "203.0.113.3:4001"}
	loneSubnetAddr     = "198.51.100.1:4001"
	// heldSubnetAddrs fill 203.0.113.0/24 to the default limit.
	heldSubnetAddrs = []string{"203.0.113.1:4001", "203.0.113.2:4001"}
)

// subnetNode is an unstarted, isolated node configured by setup.
func subnetNode(t *testing.T, setup func(*Config)) *Node {
	t.Helper()
	cfg := isolatedTestConfig("subnet-limit-" + t.Name())
	if setup != nil {
		setup(&cfg)
	}
	node, err := NewNode("subnet-limit", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

// seatHeld gives node direct sessions at addrs, named held-0, held-1, ...,
// and returns them.
func seatHeld(t *testing.T, node *Node, addrs ...string) []*recordedSession {
	t.Helper()
	held := make([]*recordedSession, len(addrs))
	for i, addr := range addrs {
		id := fmt.Sprintf("held-%d", i)
		held[i] = newRecordedSession(t)
		node.peers[id] = &peerConn{id: id, addr: addr, session: held[i].session}
	}
	return held
}

// subnetDialFixture is a node with no neighbors that may start three dials a
// pass, knowing a candidate at each of addrs by id and as a tracker seed,
// ranked in order.
func subnetDialFixture(t *testing.T, addrs []string) *Node {
	t.Helper()
	node := subnetNode(t, func(cfg *Config) { cfg.GossipSub.DOut = 3 })
	now := time.Now()
	for i, addr := range addrs {
		id := fmt.Sprintf("candidate-%d", i)
		node.knownPeers[id] = knownPeer{id: id, addr: addr, verified: true, lastSeen: now.Add(-time.Duration(i) * time.Second)}
		node.trackerSeeds[addr] = now
	}
	return node
}

// dialPasses runs one automatic dial pass of each kind over addrs, the
// fixture's candidates, and returns the addresses it chose.
var dialPasses = map[string]func(node *Node, addrs []string) []string{
	"known": func(node *Node, _ []string) []string {
		var chosen []string
		for _, target := range node.discoveredPeerTargets() {
			chosen = append(chosen, target.addr)
		}
		return chosen
	},
	"tracker_kick": func(node *Node, addrs []string) []string { return node.kickTargets(slices.Clone(addrs)) },
	"tracker_seed": func(node *Node, _ []string) []string { return node.bootstrapSeedTargets() },
}

func inSubnet(addrs []string, prefix string) int {
	subnet := netip.MustParsePrefix(prefix)
	count := 0
	for _, addr := range addrs {
		if subnet.Contains(netip.MustParseAddrPort(addr).Addr().Unmap()) {
			count++
		}
	}
	return count
}

// Every automatic dial path dials at most the subnet limit from one subnet,
// counting the dials of an earlier pass still in flight, and always dials
// the candidate of another subnet.
func TestDiscoveryDialsAtMostTheSubnetLimitFromOneSubnet(t *testing.T) {
	addrs := append(slices.Clone(crowdedSubnetAddrs), loneSubnetAddr)
	for path, pass := range dialPasses {
		t.Run(path, func(t *testing.T) {
			node := subnetDialFixture(t, addrs)
			first := pass(node, addrs)
			if got := inSubnet(first, "203.0.113.0/24"); got != 2 {
				t.Fatalf("one pass dialed %d of the crowded subnet, want 2: %v", got, first)
			}
			if !slices.Contains(first, loneSubnetAddr) {
				t.Fatalf("the candidate of another subnet was not dialed: %v", first)
			}
			if again := pass(node, addrs); inSubnet(again, "203.0.113.0/24") != 0 {
				t.Fatalf("a second pass dialed more of the crowded subnet while the first pass's dials burn: %v", again)
			}
		})
	}
}

// Candidates on a LAN or behind carrier-grade NAT, IPv4-mapped included,
// belong to no subnet: every path dials all three.
func TestDiscoveryDialsEveryCandidateOfAnExemptRange(t *testing.T) {
	ranges := map[string][]string{
		"lan":          {"192.168.1.1:4001", "192.168.1.2:4001", "192.168.1.3:4001"},
		"mapped cgnat": {"[::ffff:100.64.0.1]:4001", "[::ffff:100.64.0.2]:4001", "[::ffff:100.64.0.3]:4001"},
	}
	for name, addrs := range ranges {
		for path, pass := range dialPasses {
			t.Run(name+"/"+path, func(t *testing.T) {
				if chosen := pass(subnetDialFixture(t, addrs), addrs); len(chosen) != len(addrs) {
					t.Fatalf("dialed %v of %v", chosen, addrs)
				}
			})
		}
	}
}

// inboundAt registers an inbound session from the peer seed names at addr.
func inboundAt(t *testing.T, node *Node, seed byte, addr string) bool {
	t.Helper()
	remote := net.TCPAddrFromAddrPort(netip.MustParseAddrPort(addr))
	session := newRecordedSessionAt(t, [32]byte{seed}, [32]byte{seed}, remote)
	return node.registerPeerFrom(session.session, false, originInboundTCP)
}

// A node that serves no one refuses an inbound session from a subnet that
// already holds the limit; existing sessions stay. Other subnets, private
// addresses, anchors and nodes that serve others are not limited.
func TestInboundBeyondTheSubnetLimitIsRefused(t *testing.T) {
	cases := []struct {
		name     string
		setup    func(*Node)
		relay    bool
		anchor   bool
		held     []string
		from     string
		admitted bool
	}{
		{name: "full subnet", held: heldSubnetAddrs, from: "203.0.113.3:4001"},
		{name: "other subnet", held: heldSubnetAddrs, from: "198.51.100.1:4001", admitted: true},
		{name: "relay node", relay: true, held: heldSubnetAddrs, from: "203.0.113.3:4001", admitted: true},
		{name: "supernode", setup: func(n *Node) { n.supernodeActive = true }, held: heldSubnetAddrs, from: "203.0.113.3:4001", admitted: true},
		{name: "publicly reachable", setup: func(n *Node) { n.natProfile.Store(nat.Profile{PublicReachable: true}) }, held: heldSubnetAddrs, from: "203.0.113.3:4001", admitted: true},
		{name: "lan", held: []string{"192.168.1.10:4001", "192.168.1.11:4001"}, from: "192.168.1.12:4001", admitted: true},
		{name: "anchor held", anchor: true, held: heldSubnetAddrs, from: "203.0.113.3:4001", admitted: true},
		{name: "explicit target held", setup: func(n *Node) { n.explicitTargets["held-0"] = &explicitTarget{} }, held: heldSubnetAddrs, from: "203.0.113.3:4001", admitted: true},
		{name: "ipv6 /48", held: []string{"[2001:db8:1:1::1]:4001", "[2001:db8:1:2::1]:4001"}, from: "[2001:db8:1:3::1]:4001"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := subnetNode(t, func(cfg *Config) {
				cfg.OnionRelay.Enabled = tc.relay
				if tc.anchor {
					// A node keeps anchors only when it pins an authority.
					cfg.OnionFastAuthority = base64.StdEncoding.EncodeToString(newFastAuthority(t).Public().(ed25519.PublicKey))
				}
			})
			node.started = true
			if tc.setup != nil {
				tc.setup(node)
			}
			seatHeld(t, node, tc.held...)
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

// The inbound session of an explicit target is admitted past the limit, as
// the node's own dial to it would be; an unsolicited one is not.
func TestInboundFromAnExplicitTargetPassesTheSubnetLimit(t *testing.T) {
	node := subnetNode(t, nil)
	node.started = true
	node.rootCtx = t.Context()
	seatHeld(t, node, heldSubnetAddrs...)
	target := [32]byte{7}
	if code := node.ConnectToPeer(hex.EncodeToString(target[:])); code != MOSS_OK {
		t.Fatalf("ConnectToPeer = %d", code)
	}

	if !inboundAt(t, node, 7, "203.0.113.3:4001") {
		t.Fatal("the inbound session of an explicit target was refused")
	}
	if inboundAt(t, node, 8, "203.0.113.4:4001") {
		t.Fatal("an unsolicited inbound session past the limit was admitted")
	}
}

// relayedPeerAt is a peer seed names that this node holds over an
// established relay session and knows at addr.
func relayedPeerAt(node *Node, seed byte, addr string) string {
	remote := [32]byte{seed}
	peerID := hex.EncodeToString(remote[:])
	node.peers[peerID] = &peerConn{id: peerID, relayed: true}
	node.knownPeers[peerID] = knownPeer{id: peerID, addr: addr}
	node.relayLocals[peerID] = relayLocalSession{sessionID: peerID, remotePeerID: peerID, established: true}
	return peerID
}

// A relayed peer in a full subnet gets no direct session from an upgrade:
// the upgrade pass does not pick it, and an upgrade does not dial an address
// that moved into a full subnet after the pick.
func TestARelayUpgradeDialsNoFullSubnet(t *testing.T) {
	node := subnetNode(t, nil)
	node.started = true
	held := seatHeld(t, node, heldSubnetAddrs...)
	crowded := relayedPeerAt(node, 7, "203.0.113.3:4001")
	moving := relayedPeerAt(node, 8, "198.51.100.1:4001")

	targets := node.relayPromotionTargets()
	if slices.Contains(targets, crowded) || !slices.Contains(targets, moving) {
		t.Fatalf("upgrade pass picked %v, want only %s", targets, moving)
	}
	node.knownPeers[moving] = knownPeer{id: moving, addr: "203.0.113.4:4001"}
	if node.tryDirectUpgrade(moving, time.Second) {
		t.Fatal("an upgrade reached a direct session in a full subnet")
	}
	// An upgrade first asks its neighbors where this node is seen.
	for _, session := range held {
		if session.writeCount() != 0 {
			t.Fatal("an upgrade started toward an address that moved into a full subnet")
		}
	}
}

// A hole punch is a session both ends dial at the address the peer names:
// past the limit it is refused like an inbound one, while a dial the node
// chose itself is admitted.
func TestAHolePunchPastTheSubnetLimitIsRefused(t *testing.T) {
	node := subnetNode(t, nil)
	node.started = true
	seatHeld(t, node, heldSubnetAddrs...)
	remote := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("203.0.113.3:4001"))
	punched := newRecordedSessionAt(t, [32]byte{7}, [32]byte{7}, remote)
	if node.registerPeerFrom(punched.session, true, originHolePunchUDP) {
		t.Fatal("a hole punched session past the subnet limit was admitted")
	}
	dialed := newRecordedSessionAt(t, [32]byte{8}, [32]byte{8}, net.TCPAddrFromAddrPort(netip.MustParseAddrPort("203.0.113.4:4001")))
	if !node.registerPeerFrom(dialed.session, true, originDialTCP) {
		t.Fatal("a session this node dialed itself was refused")
	}
}

// A datagram session past the limit is refused before the node answers it:
// a datagram carrier cannot signal the refusal, so the dialer would take the
// answer as a live peer and register a session nobody reads.
func TestADatagramSessionPastTheSubnetLimitIsRefusedUnanswered(t *testing.T) {
	node := subnetNode(t, nil)
	node.started = true
	seatHeld(t, node, heldSubnetAddrs...)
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
