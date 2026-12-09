package mesh

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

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

// subnetRelays is a node whose directory holds a target and the relays
// specs name, in order, as relay-0, relay-1, ...
func subnetRelays(t *testing.T, specs []relaySpec) (*Node, []string) {
	t.Helper()
	node := subnetNode(t, nil)
	key := node.onion.key.Public()
	node.learnOnionAdvert(onionAdvert{OnionAdvert: gossip.OnionAdvert{Key: key}, peerID: "target", issued: 1})
	ids := make([]string, len(specs))
	for i, spec := range specs {
		ids[i] = fmt.Sprintf("relay-%d", i)
		role := gossip.OnionAdvert{Key: key, Relay: true, Operator: spec.operator}
		node.learnOnionAdvert(onionAdvert{OnionAdvert: role, peerID: ids[i], issued: 1})
		node.knownPeers[ids[i]] = knownPeer{id: ids[i], addr: spec.addr}
	}
	return node, ids
}

// shareASubnet reports whether two of relays are relay-0 and relay-1, the
// two the fixtures put in one subnet.
func shareASubnet(relays []string) bool {
	return slices.Contains(relays, "relay-0") && slices.Contains(relays, "relay-1")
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
