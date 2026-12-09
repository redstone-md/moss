package mesh

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// retireClock is a controlled clock for an end's relay retirements.
type retireClock struct{ at time.Time }

func (c *retireClock) now() time.Time { return c.at }

// startRetiringEnd starts an end linked to relays and returns it with the
// clock its retirements are judged by.
func startRetiringEnd(t *testing.T, o *onionNet, relays ...*Node) (*Node, *retireClock) {
	t.Helper()
	end := o.start(onionNodeSpec{links: relays})
	waitForOnionKeys(t, end, relays...)
	clock := &retireClock{at: time.Now()}
	end.onion.rendezvous.setClock(clock.now)
	return end, clock
}

func openRendezvous(t *testing.T, end *Node) string {
	t.Helper()
	address, err := end.OpenOnionRendezvous(OnionRendezvousOptions{}, 10*time.Second)
	if err != nil {
		t.Fatalf("OpenOnionRendezvous: %v", err)
	}
	return address
}

// A call that went silent is rebuilt away from the relay it waited at: the
// end retires that relay, which stops being its guard and is not drawn
// while another relay is, until the retirement runs out.
func TestARetiredRelayGoesLastUntilItsRetirementEnds(t *testing.T) {
	o := newOnionNet(t)
	first := o.start(onionNodeSpec{relay: true})
	second := o.start(onionNodeSpec{relay: true, links: []*Node{first}})
	end, clock := startRetiringEnd(t, o, first, second)
	silent := openRendezvous(t, end)
	retired := addressOf(t, silent).relay

	if err := end.RetireOnionRendezvous(silent); err != nil {
		t.Fatalf("RetireOnionRendezvous: %v", err)
	}
	if end.onion.rendezvous.currentGuard() == retired {
		t.Fatal("a retired relay is still the guard")
	}
	if end.onion.rendezvous.at(addressOf(t, silent).mailbox) != nil {
		t.Fatal("a retired rendezvous is still held")
	}
	if candidates := end.rendezvousRelays(nil, false, nil); candidates[len(candidates)-1] != retired {
		t.Fatalf("a retired relay is not drawn last: %v", candidates)
	}
	for range 3 {
		if relay := addressOf(t, openRendezvous(t, end)).relay; relay == retired {
			t.Fatal("a rendezvous waits at a relay its end retired while another is known")
		}
	}

	// Retiring the other relay just before the window ends leaves both
	// retired: the end waits at the first, which ends soonest, but only its
	// window ending makes it the guard again.
	clock.at = clock.at.Add(onionRelayRetirement - time.Second)
	for _, address := range heldAddresses(end) {
		if err := end.RetireOnionRendezvous(address); err != nil {
			t.Fatalf("RetireOnionRendezvous: %v", err)
		}
	}
	if relay := addressOf(t, openRendezvous(t, end)).relay; relay != retired || end.onion.rendezvous.currentGuard() != "" {
		t.Fatalf("inside its window a retired relay was not drawn soonest-ending first, or became the guard: %s", relay)
	}
	clock.at = clock.at.Add(time.Second)
	if relay := addressOf(t, openRendezvous(t, end)).relay; relay != retired || end.onion.rendezvous.currentGuard() != retired {
		t.Fatalf("a relay whose window ended is not drawn and kept as the guard again: %s", relay)
	}
}

// heldAddresses lists the rendezvous end holds.
func heldAddresses(end *Node) []string {
	e := end.onion.rendezvous
	e.mu.Lock()
	defer e.mu.Unlock()
	var addresses []string
	for _, held := range e.held {
		addresses = append(addresses, held.address.String())
	}
	return addresses
}

// Only an address this node opened retires anything, and only its own
// relay: a forged or foreign address changes neither the guard nor the
// rendezvous held.
func TestRetiringAnAddressThisNodeDidNotOpenChangesNothing(t *testing.T) {
	o := newOnionNet(t)
	first := o.start(onionNodeSpec{relay: true})
	second := o.start(onionNodeSpec{relay: true, links: []*Node{first}})
	end, _ := startRetiringEnd(t, o, first, second)
	held := openRendezvous(t, end)
	guard := addressOf(t, held).relay
	other := onionID(first)
	if other == guard {
		other = onionID(second)
	}
	foreign, err := newOnionRendezvous(guard)
	if err != nil {
		t.Fatal(err)
	}
	forged := addressOf(t, held).mailbox + "." + other + "." + strings.Split(held, ".")[2]

	for _, address := range []string{foreign.address.String(), forged, "not an address"} {
		if err := end.RetireOnionRendezvous(address); err == nil {
			t.Fatalf("retiring %q, which this node did not open, succeeded", address)
		}
	}
	if end.onion.rendezvous.currentGuard() != guard || end.onion.rendezvous.at(addressOf(t, held).mailbox) == nil {
		t.Fatal("a refused retirement changed the guard or dropped the rendezvous")
	}
	for range 3 {
		if relay := addressOf(t, openRendezvous(t, end)).relay; relay != guard {
			t.Fatalf("after a refused retirement a rendezvous waits at %s, not the guard", relay)
		}
	}
	if err := end.RetireOnionRendezvous(held); err != nil {
		t.Fatalf("RetireOnionRendezvous: %v", err)
	}
	if err := end.RetireOnionRendezvous(held); err == nil {
		t.Fatal("retiring the same rendezvous twice succeeded")
	}
}

// Retiring every relay never leaves an end without one: it waits at the
// relay whose retirement ends soonest, without making it the guard, so a
// contact that stays silent through every rebuild cannot stop its calls.
func TestAnEndWithEveryRelayRetiredWaitsAtTheSoonestReleased(t *testing.T) {
	o := newOnionNet(t)
	first := o.start(onionNodeSpec{relay: true})
	second := o.start(onionNodeSpec{relay: true, links: []*Node{first}})
	end, clock := startRetiringEnd(t, o, first, second)
	earlier := openRendezvous(t, end)
	if err := end.RetireOnionRendezvous(earlier); err != nil {
		t.Fatalf("RetireOnionRendezvous: %v", err)
	}
	clock.at = clock.at.Add(time.Minute)
	if err := end.RetireOnionRendezvous(openRendezvous(t, end)); err != nil {
		t.Fatalf("RetireOnionRendezvous: %v", err)
	}

	for range 3 {
		if candidates := end.rendezvousRelays(nil, false, nil); candidates[0] != addressOf(t, earlier).relay {
			t.Fatalf("retired relays are not drawn soonest released first: %v", candidates)
		}
		if relay := addressOf(t, openRendezvous(t, end)).relay; relay != addressOf(t, earlier).relay {
			t.Fatalf("with every relay retired a rendezvous waits at %s, not the soonest released", relay)
		}
	}
	if guard := end.onion.rendezvous.currentGuard(); guard != "" {
		t.Fatalf("a retired relay became the guard: %s", guard)
	}
}

// Past the retired relay limit the retirement that ends soonest is dropped,
// even when a relay was retired again after it: a relay retired a second
// time counts from its latest retirement.
func TestAFullRetiredSetDropsTheSoonestEndingRetirement(t *testing.T) {
	ends := newRendezvousEnds()
	clock := &retireClock{at: time.Now()}
	ends.setClock(clock.now)
	relay := func(i int) string { return fmt.Sprintf("%064x", i) }
	retire := func(i int) {
		t.Helper()
		rendezvous, err := newOnionRendezvous(relay(i))
		if err != nil {
			t.Fatal(err)
		}
		ends.keep(rendezvous)
		if !ends.retire(rendezvous.address) {
			t.Fatalf("relay %d was not retired", i)
		}
		clock.at = clock.at.Add(time.Second)
	}
	for i := range onionRetiredRelayLimit {
		retire(i)
	}
	retire(0)
	retire(onionRetiredRelayLimit)

	ends.mu.Lock()
	defer ends.mu.Unlock()
	if _, retired := ends.retiredUntilLocked(relay(0)); !retired {
		t.Fatal("the relay retired most recently but one was dropped")
	}
	if _, retired := ends.retiredUntilLocked(relay(1)); retired {
		t.Fatal("the soonest-ending retirement outlived a full set")
	}
}

// A token holder's rendezvous prefers fast relays, but not a retired one:
// a retired fast relay goes after a plain relay.
func TestARetiredFastRelayGoesAfterAPlainOne(t *testing.T) {
	issuer := newFastIssuer(t)
	o := newOnionNet(t)
	plain := o.start(onionNodeSpec{relay: true})
	fast := o.start(issuer.relaySpec(t, issuer.certified, plain))
	end := o.start(onionNodeSpec{maxPeers: 2, links: []*Node{plain, fast}, authority: issuer.pin()})
	waitForOnionKeys(t, end, plain, fast)
	opts := OnionRendezvousOptions{FastIssuer: issuer.keyID()}
	address, err := end.OpenOnionRendezvous(opts, 10*time.Second)
	if err != nil || addressOf(t, address).relay != onionID(fast) {
		t.Fatalf("a token holder's rendezvous did not wait at the fast relay: %v", err)
	}
	if err := end.RetireOnionRendezvous(address); err != nil {
		t.Fatalf("RetireOnionRendezvous: %v", err)
	}

	for range 3 {
		if candidates := end.rendezvousRelays(nil, false, issuer.keyID()); candidates[0] != onionID(plain) {
			t.Fatalf("a retired fast relay is drawn before a plain one: %v", candidates)
		}
		address, err := end.OpenOnionRendezvous(opts, 10*time.Second)
		if err != nil || addressOf(t, address).relay != onionID(plain) {
			t.Fatalf("a token holder's rendezvous waits at its retired fast relay: %v", err)
		}
	}
}
