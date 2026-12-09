package mesh

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
)

// rendezvousNet is a caller and a callee that each sit behind one relay of
// their own, a relay between those two, and an outsider on that middle relay
// who is handed whatever an end learned, to try finding the other with it.
type rendezvousNet struct {
	caller, callee, outsider *Node
	callerRelay, middle      *Node
	calleeRelay              *Node
}

func newRendezvousNet(t *testing.T) rendezvousNet {
	o := newOnionNet(t)
	var r rendezvousNet
	r.callerRelay = o.start(onionNodeSpec{relay: true, operator: "first"})
	r.middle = o.start(onionNodeSpec{relay: true, operator: "middle", links: []*Node{r.callerRelay}})
	r.calleeRelay = o.start(onionNodeSpec{relay: true, operator: "last", links: []*Node{r.middle}})
	r.caller = o.start(onionNodeSpec{maxPeers: 1, links: []*Node{r.callerRelay}})
	r.callee = o.start(onionNodeSpec{maxPeers: 1, links: []*Node{r.calleeRelay}})
	r.outsider = o.start(onionNodeSpec{links: []*Node{r.middle}})
	relays := []*Node{r.callerRelay, r.middle, r.calleeRelay}
	waitForOnionKeys(t, r.caller, relays...)
	waitForOnionKeys(t, r.callee, relays...)
	return r
}

// call opens a rendezvous at each end, the callee's away from the caller's
// relay, and a route each way over hops relays.
func (r rendezvousNet) call(t *testing.T, hops int, distinct bool) (callerAddress, calleeAddress string) {
	t.Helper()
	callerAddress, err := r.caller.OpenOnionRendezvous(OnionRendezvousOptions{}, 10*time.Second)
	if err != nil {
		t.Fatalf("caller OpenOnionRendezvous: %v", err)
	}
	calleeAddress, err = r.callee.OpenOnionRendezvous(OnionRendezvousOptions{Avoid: callerAddress, DistinctOperators: distinct}, 10*time.Second)
	if err != nil {
		t.Fatalf("callee OpenOnionRendezvous: %v", err)
	}
	opts := OnionRouteOptions{Hops: hops, DistinctOperators: distinct}
	if err := r.caller.OpenOnionRendezvousRoute(callerAddress, calleeAddress, opts, 10*time.Second); err != nil {
		t.Fatalf("caller route: %v", err)
	}
	if err := r.callee.OpenOnionRendezvousRoute(calleeAddress, callerAddress, opts, 10*time.Second); err != nil {
		t.Fatalf("callee route: %v", err)
	}
	return callerAddress, calleeAddress
}

func addressOf(t *testing.T, address string) rendezvousAddress {
	t.Helper()
	parsed, err := parseRendezvousAddress(address)
	if err != nil {
		t.Fatalf("address %q: %v", address, err)
	}
	return parsed
}

func TestRendezvousCarriesPacketsBothWaysUnderMailboxIDs(t *testing.T) {
	r := newRendezvousNet(t)
	toCallee, toCaller := sinkPackets(r.callee), sinkPackets(r.caller)
	callerAddress, calleeAddress := r.call(t, 2, false)

	if err := r.caller.SendOnion(addressOf(t, calleeAddress).mailbox, []byte("hello callee")); err != nil {
		t.Fatalf("caller SendOnion: %v", err)
	}
	if err := r.callee.SendOnion(addressOf(t, callerAddress).mailbox, []byte("hello caller")); err != nil {
		t.Fatalf("callee SendOnion: %v", err)
	}
	toCallee.waitFor(t, 1)
	toCaller.waitFor(t, 1)

	if string(toCallee.got[0]) != "hello callee" || toCallee.senders[0] != addressOf(t, callerAddress).mailbox {
		t.Fatalf("callee got %q from %s", toCallee.got[0], toCallee.senders[0])
	}
	if string(toCaller.got[0]) != "hello caller" || toCaller.senders[0] != addressOf(t, calleeAddress).mailbox {
		t.Fatalf("caller got %q from %s", toCaller.got[0], toCaller.senders[0])
	}
	assertNoSession(t, r.caller, r.callee)
	assertNoSession(t, r.callee, r.caller)
}

func TestNothingAnEndLearnsLocatesTheOtherEnd(t *testing.T) {
	r := newRendezvousNet(t)
	toCallee, toCaller := sinkPackets(r.callee), sinkPackets(r.caller)
	callerAddress, calleeAddress := r.call(t, 2, false)
	if err := r.caller.SendOnion(addressOf(t, calleeAddress).mailbox, []byte("ring")); err != nil {
		t.Fatalf("caller SendOnion: %v", err)
	}
	if err := r.callee.SendOnion(addressOf(t, callerAddress).mailbox, []byte("pick up")); err != nil {
		t.Fatalf("callee SendOnion: %v", err)
	}
	toCallee.waitFor(t, 1)
	toCaller.waitFor(t, 1)

	t.Run("the caller cannot find the callee", func(t *testing.T) {
		assertCannotLocate(t, r, r.caller, r.callee, calleeAddress, toCaller.senders)
	})
	t.Run("the callee cannot find the caller", func(t *testing.T) {
		assertCannotLocate(t, r, r.callee, r.caller, callerAddress, toCallee.senders)
	})
}

// assertCannotLocate hands the outsider everything learner learned about
// hidden during the call: hidden's rendezvous address and every sender id
// its packets arrived under. None of it may dial hidden, resolve to it, sit
// in learner's peer or onion tables, or carry hidden's id or advertised key.
// The same dial with hidden's real node id must work, or the failures prove
// nothing.
func assertCannotLocate(t *testing.T, r rendezvousNet, learner, hidden *Node, address string, senders []string) {
	parsed, err := parseRendezvousAddress(address)
	if err != nil {
		t.Fatal(err)
	}
	learned := append([]string{parsed.mailbox}, senders...)
	hiddenID := onionID(hidden)
	hiddenKey := hidden.onion.key.Public()
	if strings.Contains(address, hiddenID) || bytes.Equal(parsed.key, hiddenKey) {
		t.Fatal("the rendezvous address names the hidden end's node or its advertised onion key")
	}
	for _, id := range learned {
		if id == hiddenID {
			t.Fatal("a sender id the learner saw is the hidden end's node id")
		}
		if r.outsider.tryDirectConnect(id, 2*time.Second) {
			t.Fatalf("an id learned in the call (%s) dials a node", id[:8])
		}
		if _, err := r.outsider.ResolveRoute(id); err == nil {
			t.Fatalf("an id learned in the call (%s) resolves to a route", id[:8])
		}
		for _, node := range []*Node{learner, r.outsider} {
			node.mu.RLock()
			_, known := node.knownPeers[id]
			node.mu.RUnlock()
			if _, advertised := node.onion.directory.snapshot()[id]; known || advertised {
				t.Fatalf("an id learned in the call (%s) sits in a peer or onion table", id[:8])
			}
		}
	}
	for _, advert := range r.outsider.onion.directory.snapshot() {
		if bytes.Equal(advert.Key, parsed.key) {
			t.Fatalf("the rendezvous key is advertised by node %s", advert.peerID[:8])
		}
	}
	if !r.outsider.tryDirectConnect(hiddenID, 10*time.Second) {
		t.Fatal("control failed: the outsider cannot dial the hidden end's real node id either")
	}
}

func TestNoRelayOfARendezvousRouteSeesBothEnds(t *testing.T) {
	for _, hops := range []int{2, 3} {
		t.Run(map[int]string{2: "two relays", 3: "three relays"}[hops], func(t *testing.T) {
			r := newRendezvousNet(t)
			seen := tapOnionNodes(r.callerRelay, r.middle, r.calleeRelay)
			sink := sinkPackets(r.callee)
			_, calleeAddress := r.call(t, hops, false)
			if err := r.caller.SendOnion(addressOf(t, calleeAddress).mailbox, []byte("secret")); err != nil {
				t.Fatalf("SendOnion: %v", err)
			}
			sink.waitFor(t, 1)

			seen.mu.Lock()
			defer seen.mu.Unlock()
			for relay, events := range seen.byNode {
				for _, event := range events {
					if event.knows(r.caller) && event.knows(r.callee) {
						t.Fatalf("relay %s saw both ends", relay[:8])
					}
					if bytes.Contains(event.peeled, []byte("secret")) {
						t.Fatalf("relay %s read the payload", relay[:8])
					}
				}
			}
		})
	}
}

func TestMaximumModeRoutesThroughThreeOperators(t *testing.T) {
	r := newRendezvousNet(t)
	_, calleeAddress := r.call(t, 3, true)

	relays, ok := r.caller.OnionRouteRelays(addressOf(t, calleeAddress).mailbox)
	if !ok || len(relays) != 3 {
		t.Fatalf("route relays %v", relays)
	}
	want := []string{"first", "middle", "last"}
	for i, relay := range relays {
		if relay.Operator != want[i] {
			t.Fatalf("relay %d is run by %q, want %q (route %v)", i+1, relay.Operator, want[i], relays)
		}
	}
}

func TestMaximumModeRefusesARouteWithoutADistinctOperator(t *testing.T) {
	o := newOnionNet(t)
	callerRelay := o.start(onionNodeSpec{relay: true, operator: "same"})
	middle := o.start(onionNodeSpec{relay: true, operator: "same", links: []*Node{callerRelay}})
	calleeRelay := o.start(onionNodeSpec{relay: true, operator: "other", links: []*Node{middle}})
	caller := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{callerRelay}})
	callee := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{calleeRelay}})
	waitForOnionKeys(t, caller, callerRelay, middle, calleeRelay)
	callerAddress, err := caller.OpenOnionRendezvous(OnionRendezvousOptions{}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	calleeAddress, err := callee.OpenOnionRendezvous(OnionRendezvousOptions{Avoid: callerAddress, DistinctOperators: true}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	err = caller.OpenOnionRendezvousRoute(callerAddress, calleeAddress, OnionRouteOptions{Hops: 3, DistinctOperators: true}, 5*time.Second)
	if !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("a 3-operator route with only 2 operators returned %v", err)
	}
}

func TestARendezvousNeverWaitsAtTheOtherEndsRelay(t *testing.T) {
	r := newRendezvousNet(t)
	callerAddress, err := r.caller.OpenOnionRendezvous(OnionRendezvousOptions{}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		calleeAddress, err := r.callee.OpenOnionRendezvous(OnionRendezvousOptions{Avoid: callerAddress}, 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		caller, _ := parseRendezvousAddress(callerAddress)
		callee, _ := parseRendezvousAddress(calleeAddress)
		if caller.relay == callee.relay {
			t.Fatal("both ends wait at one relay, which then holds both sessions")
		}
	}
}

func TestARelayWithoutConsentHoldsNoMailbox(t *testing.T) {
	o := newOnionNet(t)
	unwilling := o.start(onionNodeSpec{})
	end := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{unwilling}})
	waitForPeerCount(t, end, 1)
	rendezvous, err := newOnionRendezvous(onionID(unwilling))
	if err != nil {
		t.Fatal(err)
	}

	if end.registerMailbox(rendezvous, 3*time.Second) {
		t.Fatal("a relay that never opted in took a mailbox")
	}
}

// Mailbox registrations draw on the relay owner's budget like the packets
// they bring: a relay over its limit takes no more.
func TestARelayOverItsLimitHoldsNoMoreMailboxes(t *testing.T) {
	o := newOnionNet(t)
	relay := o.start(onionNodeSpec{relay: true, limitKiB: 1})
	end := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{relay}})
	waitForPeerCount(t, end, 1)

	for range 64 {
		rendezvous, err := newOnionRendezvous(onionID(relay))
		if err != nil {
			t.Fatal(err)
		}
		if !end.registerMailbox(rendezvous, 3*time.Second) {
			return
		}
	}
	t.Fatal("a relay with 1 KiB/s took 64 mailboxes at once")
}

// Only the holder of a mailbox key can register it, so whoever learned an
// address cannot divert the packets sent to it.
func TestAMailboxCannotBeClaimedWithoutItsKey(t *testing.T) {
	r := newRendezvousNet(t)
	sink := sinkPackets(r.callee)
	_, calleeAddress := r.call(t, 2, false)
	parsed, _ := parseRendezvousAddress(calleeAddress)
	thief, err := newOnionRendezvous(parsed.relay)
	if err != nil {
		t.Fatal(err)
	}
	r.outsider.tryDirectConnect(parsed.relay, 5*time.Second)
	r.outsider.mu.RLock()
	relay := r.outsider.peers[parsed.relay]
	r.outsider.mu.RUnlock()
	if relay == nil {
		t.Fatal("outsider could not reach the callee's relay")
	}
	r.outsider.sendOrEnqueue(relay, gossip.Envelope{
		Type:      gossip.TypeOnionMailbox,
		RequestID: newLegID(),
		Mailbox:   parsed.mailbox,
		Signature: ed25519.Sign(thief.signer, onionMailboxSigned(parsed.relay, parsed.mailbox)),
	})
	time.Sleep(200 * time.Millisecond)

	if err := r.caller.SendOnion(parsed.mailbox, []byte("still mine")); err != nil {
		t.Fatalf("SendOnion: %v", err)
	}
	sink.waitFor(t, 1)
	if owner := r.calleeRelay.mailboxOwner(parsed.mailbox); owner == nil || owner.id != onionID(r.callee) {
		t.Fatal("the mailbox changed hands without its key")
	}
}

// A mailbox opens only with its own key. Whoever suspects which node holds a
// mailbox cannot seal a probe for that node's advertised key, send it to the
// mailbox and learn from the answer that they guessed right.
func TestAMailboxNeverOpensWithTheNodeKey(t *testing.T) {
	r := newRendezvousNet(t)
	_, calleeAddress := r.call(t, 2, false)
	parsed, _ := parseRendezvousAddress(calleeAddress)
	waitForOnionKeys(t, r.outsider, r.middle, r.calleeRelay, r.callee)
	directory := r.outsider.onion.directory.snapshot()
	probe := func(key []byte, signedFor string) error {
		route := &onionRoute{
			target:  parsed.mailbox,
			relays:  []string{onionID(r.middle), parsed.relay},
			keys:    [][]byte{directory[onionID(r.middle)].Key, directory[parsed.relay].Key, key},
			mailbox: true,
		}
		exit := append([]byte{onionKindProbe}, r.outsider.identity.PublicKeyBytes()...)
		exit = append(exit, r.outsider.identity.Sign(onionExitSigned(decodePeerID(signedFor), onionKindProbe, nil))...)
		done := make(chan error, 1)
		if err := r.outsider.sendOnionPacket(route, exit, done); err != nil {
			return err
		}
		select {
		case err := <-done:
			return err
		case <-time.After(3 * time.Second):
			return ErrOnionTimeout
		}
	}

	if err := probe(r.callee.onion.key.Public(), onionID(r.callee)); err == nil {
		t.Fatal("a probe sealed for the callee's node key and sent to its mailbox was answered")
	}
	if err := probe(parsed.key, parsed.mailbox); err != nil {
		t.Fatalf("control failed: a probe sealed for the mailbox key was not answered: %v", err)
	}
}
