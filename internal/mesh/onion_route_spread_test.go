package mesh

import (
	"encoding/hex"
	"errors"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
)

// relaySpec is a consenting relay a route fixture knows: where this node
// would reach it, and who it says runs it.
type relaySpec struct {
	addr, operator string
}

func relaysAt(addrs ...string) []relaySpec {
	specs := make([]relaySpec, len(addrs))
	for i, addr := range addrs {
		specs[i] = relaySpec{addr: addr}
	}
	return specs
}

// relayKey is the session key of the fixture's i-th relay; its peer id is
// the key in hex.
func relayKey(i int) [32]byte {
	return [32]byte{0xa0 + byte(i)}
}

// subnetRelays is a node whose directory holds a target and the relays
// specs name, in order, returning their ids.
func subnetRelays(t *testing.T, specs []relaySpec) (*Node, []string) {
	t.Helper()
	node := subnetNode(t, nil)
	key := node.onion.key.Public()
	node.learnOnionAdvert(onionAdvert{OnionAdvert: gossip.OnionAdvert{Key: key}, peerID: "target", issued: 1})
	ids := make([]string, len(specs))
	for i, spec := range specs {
		id := relayKey(i)
		ids[i] = hex.EncodeToString(id[:])
		role := gossip.OnionAdvert{Key: key, Relay: true, Operator: spec.operator}
		node.learnOnionAdvert(onionAdvert{OnionAdvert: role, peerID: ids[i], issued: 1})
		node.knownPeers[ids[i]] = knownPeer{id: ids[i], addr: spec.addr}
	}
	return node, ids
}

// shareASubnet reports whether relays hold both ids[0] and ids[1], the two
// the fixtures put in one subnet.
func shareASubnet(relays, ids []string) bool {
	return slices.Contains(relays, ids[0]) && slices.Contains(relays, ids[1])
}

// An onion route never holds two relays of one subnet, picked or named,
// to a node or between rendezvous.
func TestOnionRouteNeverHoldsTwoRelaysOfOneSubnet(t *testing.T) {
	node, ids := subnetRelays(t, relaysAt("203.0.113.1:4001", "203.0.113.2:4001", "198.51.100.1:4001", "192.0.2.1:4001"))
	for range 50 {
		route, err := node.buildOnionRoute("target", OnionRouteOptions{Hops: 3})
		if err != nil {
			t.Fatalf("a route over three subnets failed: %v", err)
		}
		if shareASubnet(route.relays, ids) {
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
		if shareASubnet(route.relays, ids) {
			t.Fatalf("rendezvous route %v holds two relays of one subnet", route.relays)
		}
		if waits := node.rendezvousRelays(&local.address, false, nil); slices.Contains(waits, ids[1]) {
			t.Fatalf("a rendezvous may wait at %s, in the subnet of the other end's relay: %v", ids[1], waits)
		}
	}
}

// Too few subnets fail a route, to a node or between rendezvous, and the
// error says so.
func TestOnionRouteOfTooFewSubnetsSaysSo(t *testing.T) {
	node, ids := subnetRelays(t, relaysAt("203.0.113.1:4001", "203.0.113.2:4001", "198.51.100.1:4001"))
	_, err := node.buildOnionRoute("target", OnionRouteOptions{Hops: 3})
	assertNeedsDistinctSubnets(t, err)

	local, err := newOnionRendezvous(ids[0])
	if err != nil {
		t.Fatal(err)
	}
	remote := rendezvousAddress{mailbox: "mailbox", relay: ids[2], key: node.onion.key.Public()}
	_, err = node.buildRendezvousRoute(local, remote, OnionRouteOptions{Hops: 3})
	assertNeedsDistinctSubnets(t, err)
}

func assertNeedsDistinctSubnets(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrOnionNoRoute) || !strings.Contains(err.Error(), "relays from distinct subnets") {
		t.Fatalf("relays over too few subnets returned %v", err)
	}
}

// A route is found whenever relays apart in both subnet and operator
// exist, whichever relay is drawn first.
func TestOnionRouteFindsRelaysApartInSubnetAndOperator(t *testing.T) {
	node, ids := subnetRelays(t, []relaySpec{
		{addr: "203.0.113.1:4001", operator: "one"},
		{addr: "198.51.100.1:4001", operator: "one"},
		{addr: "203.0.113.2:4001", operator: "two"},
	})
	for range 50 {
		route, err := node.buildOnionRoute("target", OnionRouteOptions{Hops: 2, DistinctOperators: true})
		if err != nil {
			t.Fatalf("no route although %s and %s are apart: %v", ids[1], ids[2], err)
		}
		if !slices.Contains(route.relays, ids[1]) || !slices.Contains(route.relays, ids[2]) {
			t.Fatalf("route %v, want %s and %s", route.relays, ids[1], ids[2])
		}
	}
}

// Relays on loopback or a LAN, as in local rigs, share no subnet.
func TestOnionRouteTakesRelaysOfOneLAN(t *testing.T) {
	node, _ := subnetRelays(t, relaysAt("192.168.1.10:4001", "192.168.1.11:4001", "127.0.0.1:4001"))
	if _, err := node.buildOnionRoute("target", OnionRouteOptions{Hops: 3}); err != nil {
		t.Fatalf("relays of one LAN made no route: %v", err)
	}
}

// awaitDirectWait returns once a direct connect to peerID waits for its
// session, failing the test after a few seconds.
func awaitDirectWait(t *testing.T, node *Node, peerID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		node.mu.RLock()
		waiting := node.directWaits[peerID] != nil
		node.mu.RUnlock()
		if waiting {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the node never waited for its relay's session")
		}
		runtime.Gosched()
	}
}

// A relay this node picked for its own route or rendezvous is reached even
// when its subnet holds the neighbor limit: the route's own subnet rule chose
// it. The relay's hole punch lands, and the first hop opens.
func TestAnOwnRelayInAFullSubnetIsReached(t *testing.T) {
	cases := map[string]struct {
		relays []string
		open   func(node *Node, ids []string) error
	}{
		"route first hop": {
			relays: []string{"203.0.113.3:4001", "198.51.100.1:4001"},
			open: func(node *Node, ids []string) error {
				route, err := node.buildOnionRoute("target", OnionRouteOptions{Relays: ids})
				if err != nil {
					return err
				}
				return node.confirmOnionRoute(route, time.Second)
			},
		},
		"rendezvous relay": {
			relays: []string{"203.0.113.3:4001"},
			open: func(node *Node, _ []string) error {
				_, err := node.openOnionRendezvous(OnionRendezvousOptions{}, time.Second)
				return err
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			node, ids := subnetRelays(t, relaysAt(tc.relays...))
			node.started = true
			seatHeld(t, node, heldSubnetAddrs...)
			opened := make(chan error, 1)
			go func() { opened <- tc.open(node, ids) }()
			awaitDirectWait(t, node, ids[0])

			remote := net.UDPAddrFromAddrPort(netip.MustParseAddrPort(tc.relays[0]))
			punched := newRecordedSessionAt(t, relayKey(0), relayKey(0), remote)
			if !node.registerPeerFrom(punched.session, true, originHolePunchUDP) {
				t.Fatal("the hole punch of this node's own relay was refused")
			}
			var hop *OnionHopError
			if err := <-opened; errors.As(err, &hop) && hop.Hop == 1 {
				t.Fatalf("the first hop did not open: %v", err)
			}
		})
	}
}
