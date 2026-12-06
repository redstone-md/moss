package mesh

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

// onionChain starts relays linked in a line, a target linked to the last and
// reachable by every relay, and a sender with room for one link only, to the
// first relay; then waits until the sender's directory knows every key the
// route needs.
func onionChain(t *testing.T, relays int) (sender *Node, hops []*Node, target *Node) {
	o := newOnionNet(t)
	for i := 0; i < relays; i++ {
		spec := onionNodeSpec{relay: true}
		if i > 0 {
			spec.links = []*Node{hops[i-1]}
		}
		hops = append(hops, o.start(spec))
	}
	target = o.start(onionNodeSpec{links: []*Node{hops[relays-1]}})
	sender = o.start(onionNodeSpec{maxPeers: 1, links: []*Node{hops[0]}})
	waitForOnionKeys(t, sender, append(append([]*Node(nil), hops...), target)...)
	return sender, hops, target
}

func TestOnionPacketReachesTargetOverTwoRelays(t *testing.T) {
	sender, hops, target := onionChain(t, 2)
	sink := sinkPackets(target)

	if err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: 2}, 10*time.Second); err != nil {
		t.Fatalf("OpenOnionRoute: %v", err)
	}
	if err := sender.SendOnion(onionID(target), []byte("over two relays")); err != nil {
		t.Fatalf("SendOnion: %v", err)
	}

	sink.waitFor(t, 1)
	if string(sink.got[0]) != "over two relays" || sink.senders[0] != onionID(sender) {
		t.Fatalf("target got %q from %s", sink.got[0], sink.senders[0])
	}
	relays, _ := sender.OnionRouteRelays(onionID(target))
	if len(relays) != 2 || relays[0].ID != onionID(hops[0]) || relays[1].ID != onionID(hops[1]) {
		t.Fatalf("route runs through %v", relays)
	}
	assertNoSession(t, sender, target)
	assertNoSession(t, target, sender)
}

func TestOnionPacketReachesTargetOverThreeRelays(t *testing.T) {
	sender, _, target := onionChain(t, 3)
	sink := sinkPackets(target)

	if err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: 3}, 10*time.Second); err != nil {
		t.Fatalf("OpenOnionRoute: %v", err)
	}
	payload := bytes.Repeat([]byte{0x7e}, MaxOnionPayload(3))
	if err := sender.SendOnion(onionID(target), payload); err != nil {
		t.Fatalf("SendOnion: %v", err)
	}

	sink.waitFor(t, 1)
	if !bytes.Equal(sink.got[0], payload) {
		t.Fatalf("target got %d bytes, want the %d sent", len(sink.got[0]), len(payload))
	}
	assertNoSession(t, sender, target)
}

func TestOnionRouteNeedsEnoughConsentingRelays(t *testing.T) {
	sender, _, target := onionChain(t, 2)

	err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: 3}, time.Second)
	if !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("a 3-relay route over 2 consenting relays returned %v", err)
	}
}

func TestOnionRelayWithoutConsentRefusesToForward(t *testing.T) {
	o := newOnionNet(t)
	willing := o.start(onionNodeSpec{relay: true})
	unwilling := o.start(onionNodeSpec{links: []*Node{willing}})
	target := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{unwilling}})
	sender := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{willing}})
	waitForOnionKeys(t, sender, willing, unwilling, target)
	reached := tapOnionNodes(target)

	route := OnionRouteOptions{Relays: []string{onionID(willing), onionID(unwilling)}}
	err := sender.OpenOnionRoute(onionID(target), route, 10*time.Second)

	var hopErr *OnionHopError
	if !errors.As(err, &hopErr) || hopErr.Hop != 2 || hopErr.Reason != OnionRelayRefused {
		t.Fatalf("route through a relay that never opted in returned %v", err)
	}
	reached.mu.Lock()
	defer reached.mu.Unlock()
	if len(reached.byNode[onionID(target)]) != 0 {
		t.Fatal("the unwilling relay forwarded the packet anyway")
	}
}

func TestOnionRelayFailureIsReportedToSender(t *testing.T) {
	sender, hops, target := onionChain(t, 2)
	sink := sinkPackets(target)
	if err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: 2}, 10*time.Second); err != nil {
		t.Fatalf("OpenOnionRoute: %v", err)
	}

	hops[1].Stop()
	waitForPeerGone(t, hops[0], onionID(hops[1]))

	var err error
	deadline := time.Now().Add(10 * time.Second)
	for err == nil && time.Now().Before(deadline) {
		err = sender.SendOnion(onionID(target), []byte("into a dead relay"))
		time.Sleep(50 * time.Millisecond)
	}
	var hopErr *OnionHopError
	if !errors.As(err, &hopErr) || hopErr.Hop != 2 || hopErr.Reason != OnionHopUnreachable {
		t.Fatalf("send through a stopped second relay returned %v", err)
	}
	if sink.count() != 0 {
		t.Fatal("a packet reached the target although its relay was down")
	}
}

func TestOnionFirstRelayFailureIsReportedToSender(t *testing.T) {
	sender, hops, target := onionChain(t, 2)
	hops[0].Stop()
	waitForPeerGone(t, sender, onionID(hops[0]))

	err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Relays: []string{onionID(hops[0]), onionID(hops[1])}}, 2*time.Second)

	var hopErr *OnionHopError
	if !errors.As(err, &hopErr) || hopErr.Hop != 1 || hopErr.Reason != OnionHopUnreachable {
		t.Fatalf("route through a stopped first relay returned %v", err)
	}
}

func TestOnionRelayEnforcesItsBandwidthLimit(t *testing.T) {
	o := newOnionNet(t)
	limited := o.start(onionNodeSpec{relay: true, limitKiB: 8})
	second := o.start(onionNodeSpec{relay: true, links: []*Node{limited}})
	target := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{second}})
	sender := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{limited}})
	waitForOnionKeys(t, sender, limited, second, target)
	sink := sinkPackets(target)
	route := OnionRouteOptions{Relays: []string{onionID(limited), onionID(second)}}
	if err := sender.OpenOnionRoute(onionID(target), route, 10*time.Second); err != nil {
		t.Fatalf("OpenOnionRoute: %v", err)
	}

	start := time.Now()
	var err error
	sent := 0
	for deadline := start.Add(5 * time.Second); err == nil && time.Now().Before(deadline); sent++ {
		err = sender.SendOnion(onionID(target), []byte{byte(sent)})
		if sent > 40 {
			time.Sleep(20 * time.Millisecond)
		}
	}

	var hopErr *OnionHopError
	if !errors.As(err, &hopErr) || hopErr.Hop != 1 || hopErr.Reason != OnionRelayOverLimit {
		t.Fatalf("a burst over the relay's limit returned %v", err)
	}
	// 8 KiB of burst plus 8 KiB/s of refill admits a handful of 2 KiB
	// packets in this window, never the whole burst.
	allowance := int((8*1024 + 8*1024*time.Since(start).Seconds()) / float64(onionWireSize))
	if delivered := sink.count(); delivered > allowance {
		t.Fatalf("relay forwarded %d packets, its limit allows %d", delivered, allowance)
	}
}

// The sender id a target reports is proven by the sender's signature sealed
// inside the innermost layer: a packet naming someone else is dropped.
func TestOnionTargetDropsAPacketWithAForgedSender(t *testing.T) {
	sender, hops, target := onionChain(t, 2)
	sink := sinkPackets(target)
	if err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: 2}, 10*time.Second); err != nil {
		t.Fatalf("OpenOnionRoute: %v", err)
	}
	sender.onion.mu.Lock()
	route := sender.onion.routes[onionID(target)]
	sender.onion.mu.Unlock()

	forged := sender.onionExit(route, onionKindData, []byte("from someone else"))
	impersonated := hops[0].PublicKey()
	copy(forged[1:onionSenderEnd], impersonated[:])
	if err := sender.sendOnionPacket(route, forged, nil); err != nil {
		t.Fatalf("sendOnionPacket: %v", err)
	}
	if err := sender.SendOnion(onionID(target), []byte("genuine")); err != nil {
		t.Fatalf("SendOnion: %v", err)
	}

	// Both packets ride the same relays and delivery queue in order, so a
	// forged packet that got through would arrive first.
	sink.waitFor(t, 1)
	if string(sink.got[0]) != "genuine" || sink.senders[0] != onionID(sender) {
		t.Fatalf("target accepted %q from %s first", sink.got[0], sink.senders[0])
	}
}

// Withdrawing consent reaches senders, and replaying the relay's older,
// consenting advert does not bring it back.
func TestOnionRelayThatWithdrawsConsentIsNoLongerPicked(t *testing.T) {
	sender, hops, target := onionChain(t, 2)
	consenting := hops[1].onion.localAdvert().envelope()

	hops[1].SetOnionRelay(OnionRelayConfig{})
	deadline := time.Now().Add(10 * time.Second)
	for sender.onion.directory.snapshot()[onionID(hops[1])].Relay && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	sender.handleOnionAdvert(nil, consenting)

	err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: 2}, time.Second)
	if !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("a route needing the withdrawn relay returned %v", err)
	}
}

// With DistinctOperators no two hops of a route, the target included, share
// an operator, whether the sender names the relays or Moss picks them.
func TestDistinctOperatorsHoldOnEveryRouteToANode(t *testing.T) {
	o := newOnionNet(t)
	first := o.start(onionNodeSpec{relay: true, operator: "shared"})
	second := o.start(onionNodeSpec{relay: true, operator: "other", links: []*Node{first}})
	target := o.start(onionNodeSpec{operator: "shared", links: []*Node{second}})
	sender := o.start(onionNodeSpec{maxPeers: 1, links: []*Node{first}})
	waitForOnionKeys(t, sender, first, second, target)
	named := []string{onionID(first), onionID(second)}

	for name, opts := range map[string]OnionRouteOptions{
		"picked":         {Hops: 2, DistinctOperators: true},
		"named":          {Relays: named, DistinctOperators: true},
		"named reversed": {Relays: []string{onionID(second), onionID(first)}, DistinctOperators: true},
	} {
		if err := sender.OpenOnionRoute(onionID(target), opts, 5*time.Second); !errors.Is(err, ErrOnionNoRoute) {
			t.Fatalf("%s relays sharing the target's operator returned %v", name, err)
		}
	}
	if err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Relays: named}, 10*time.Second); err != nil {
		t.Fatalf("control: the same relays without DistinctOperators: %v", err)
	}
}

// A route kind refuses an option it cannot use instead of ignoring it.
func TestARouteRefusesOptionsItsKindCannotUse(t *testing.T) {
	node := newOnionNet(t).start(onionNodeSpec{})
	key := node.onion.key.Public()
	address := rendezvousAddress{mailbox: onionID(node), relay: onionID(node), key: key}.String()

	if err := node.OpenOnionRoute(onionID(node), OnionRouteOptions{Tokens: [][]byte{{1}, {2}}}, time.Second); !errors.Is(err, ErrOnionOptionInvalid) {
		t.Fatalf("a route to a node id paid with tokens returned %v", err)
	}
	named := OnionRouteOptions{Relays: []string{onionID(node), onionID(node)}}
	if err := node.OpenOnionRendezvousRoute(address, address, named, time.Second); !errors.Is(err, ErrOnionOptionInvalid) {
		t.Fatalf("a rendezvous route through named relays returned %v", err)
	}
}
