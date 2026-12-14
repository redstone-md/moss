package mesh

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
)

// choiceRelay is a consenting relay a choice fixture knows: the subnet
// this node reaches it in, who runs it, whether this node holds a session
// with it, and the issuer whose tokens it redeems as a fast relay.
type choiceRelay struct {
	id, subnet, operator string
	connected            bool
	fastIssuer           []byte
}

// choiceOver is a choice by the node "local" over relays and a target that
// is no relay.
func choiceOver(relays ...choiceRelay) relayChoice {
	directory := onionAdverts{"target": {peerID: "target"}}
	known := make(map[string]choiceRelay, len(relays))
	for _, relay := range relays {
		known[relay.id] = relay
		advert := onionAdvert{peerID: relay.id, OnionAdvert: gossip.OnionAdvert{Relay: true, Operator: relay.operator}}
		if relay.fastIssuer != nil {
			advert.FastIssuer, advert.fastUntil = relay.fastIssuer, time.Now().Add(time.Hour)
		}
		directory[relay.id] = advert
	}
	return relayChoice{
		local:     "local",
		directory: directory,
		subnet:    func(id string) string { return known[id].subnet },
		connected: func(id string) bool { return known[id].connected },
	}
}

// waitedAt is an end whose last rendezvous waited at each of relays in
// turn, the last being its guard.
func waitedAt(t *testing.T, relays ...string) (*rendezvousEnds, []*onionRendezvous) {
	t.Helper()
	ends := newRendezvousEnds()
	held := make([]*onionRendezvous, len(relays))
	for i, relay := range relays {
		rendezvous, err := newOnionRendezvous(relay)
		if err != nil {
			t.Fatal(err)
		}
		ends.keep(rendezvous)
		held[i] = rendezvous
	}
	return ends, held
}

// A drawn route shows this node's address to a relay that already has it.
func TestRelayChoiceStartsARouteAtARelayThisNodeHolds(t *testing.T) {
	choice := choiceOver(
		choiceRelay{id: "a", subnet: "net-a"},
		choiceRelay{id: "b", subnet: "net-b"},
		choiceRelay{id: "held", subnet: "net-c", connected: true},
		choiceRelay{id: "d", subnet: "net-d"},
	)
	for range 50 {
		relays, err := choice.toNode("target", OnionRouteOptions{Hops: 3})
		if err != nil {
			t.Fatal(err)
		}
		if relays[0] != "held" {
			t.Fatalf("route %v starts at %s, want the relay this node holds a session with", relays, relays[0])
		}
	}
}

// Neither end of a route relays for it, although each may consent to relay.
func TestRelayChoiceNeverDrawsAnEndOfTheRoute(t *testing.T) {
	choice := choiceOver(
		choiceRelay{id: "local", connected: true},
		choiceRelay{id: "target", connected: true},
		choiceRelay{id: "a"},
		choiceRelay{id: "b"},
	)
	for range 50 {
		relays, err := choice.toNode("target", OnionRouteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if slices.Contains(relays, "local") || slices.Contains(relays, "target") {
			t.Fatalf("route %v runs through one of its own ends", relays)
		}
	}
	if _, err := choice.toNode("target", OnionRouteOptions{Hops: 3}); !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("three relays out of two that qualify returned %v", err)
	}
}

func TestRelayChoiceRefusesNamedRelaysThatRepeat(t *testing.T) {
	choice := choiceOver(choiceRelay{id: "a"}, choiceRelay{id: "b"})
	for name, named := range map[string][]string{
		"a relay twice":  {"a", "a"},
		"the target":     {"a", "target"},
		"this node":      {"local", "b"},
		"too few relays": {"a"},
	} {
		if _, err := choice.toNode("target", OnionRouteOptions{Relays: named}); !errors.Is(err, ErrOnionNoRoute) {
			t.Fatalf("%s: named relays %v returned %v", name, named, err)
		}
	}
	relays, err := choice.toNode("target", OnionRouteOptions{Relays: []string{"b", "a"}})
	if err != nil || !slices.Equal(relays, []string{"b", "a"}) {
		t.Fatalf("named relays came back as %v, %v: want them in the order named", relays, err)
	}
}

// A route between rendezvous runs from the local end's relay to the remote
// end's, and a relay drawn between them shares a subnet with neither.
func TestRelayChoiceBetweenRendezvousKeepsTheEndsAndDrawsTheMiddleApart(t *testing.T) {
	choice := choiceOver(
		choiceRelay{id: "near", subnet: "net-a"},
		choiceRelay{id: "far", subnet: "net-b"},
		choiceRelay{id: "beside-near", subnet: "net-a", connected: true},
		choiceRelay{id: "beside-far", subnet: "net-b"},
		choiceRelay{id: "apart", subnet: "net-c"},
	)
	for range 50 {
		relays, err := choice.betweenRendezvous("near", "far", OnionRouteOptions{Hops: 3})
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"near", "apart", "far"}; !slices.Equal(relays, want) {
			t.Fatalf("route runs through %v, want %v", relays, want)
		}
	}
	relays, err := choice.betweenRendezvous("near", "far", OnionRouteOptions{})
	if err != nil || !slices.Equal(relays, []string{"near", "far"}) {
		t.Fatalf("a two-relay route runs through %v, %v: want the two ends' relays", relays, err)
	}
	for name, ends := range map[string][2]string{
		"one relay for both ends":      {"near", "near"},
		"this node as the far relay":   {"near", "local"},
		"ends' relays of one subnet":   {"near", "beside-near"},
		"more relays than a route has": {"apart", "near"},
	} {
		hops := 2
		if name == "more relays than a route has" {
			hops = MaxOnionRelays + 1
		}
		if _, err := choice.betweenRendezvous(ends[0], ends[1], OnionRouteOptions{Hops: hops}); !errors.Is(err, ErrOnionNoRoute) {
			t.Fatalf("%s returned %v", name, err)
		}
	}
}

// The relays an end may wait at come in one order: fast relays for the
// issuer whose tokens it holds, then its guard, then relays it holds a
// session with, then the rest, and the relays it retired after all of
// them.
func TestRelayChoiceOrdersTheRelaysToWaitAt(t *testing.T) {
	issuer := []byte("issuer")
	choice := choiceOver(
		choiceRelay{id: "plain"},
		choiceRelay{id: "held", connected: true},
		choiceRelay{id: "guard"},
		choiceRelay{id: "fast", fastIssuer: issuer},
		choiceRelay{id: "fast-for-another", fastIssuer: []byte("another")},
		choiceRelay{id: "retired", connected: true, fastIssuer: issuer},
	)
	ends, held := waitedAt(t, "retired", "guard")
	if !ends.retire(held[0].address) {
		t.Fatal("the end did not hold the rendezvous it retires")
	}
	for range 50 {
		waits := choice.toWaitAt(nil, false, issuer, ends)
		if got := waits[:3]; !slices.Equal(got, []string{"fast", "guard", "held"}) {
			t.Fatalf("a token holder waits first at %v, want the fast relay, the guard, the held one", got)
		}
		if last := waits[len(waits)-1]; len(waits) != 6 || last != "retired" {
			t.Fatalf("relays to wait at are %v, want all six with the retired one last", waits)
		}
		if got := choice.toWaitAt(nil, false, nil, ends)[:2]; !slices.Equal(got, []string{"guard", "held"}) {
			t.Fatalf("an end without tokens waits first at %v, want its guard, then the held relay", got)
		}
	}
}

// An end that answers a rendezvous waits at no relay beside the other
// end's: not the same relay, and none of its subnet or, when operators are
// kept distinct, of its operator.
func TestRelayChoiceWaitsApartFromTheOtherEnd(t *testing.T) {
	choice := choiceOver(
		choiceRelay{id: "theirs", subnet: "net-a", operator: "one"},
		choiceRelay{id: "same-subnet", subnet: "net-a", operator: "two"},
		choiceRelay{id: "same-operator", subnet: "net-b", operator: "one"},
		choiceRelay{id: "apart", subnet: "net-c", operator: "three"},
	)
	ends := newRendezvousEnds()
	avoid := &rendezvousAddress{relay: "theirs"}

	waits := choice.toWaitAt(avoid, false, nil, ends)
	slices.Sort(waits)
	if want := []string{"apart", "same-operator"}; !slices.Equal(waits, want) {
		t.Fatalf("relays to wait at are %v, want %v", waits, want)
	}
	if waits := choice.toWaitAt(avoid, true, nil, ends); !slices.Equal(waits, []string{"apart"}) {
		t.Fatalf("with distinct operators the relays to wait at are %v, want only the one apart", waits)
	}
}
