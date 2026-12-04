package mesh

import (
	"bytes"
	"encoding/hex"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
)

// onionSightings collects everything relays saw while forwarding.
type onionSightings struct {
	mu     sync.Mutex
	byNode map[string][]onionTapEvent
}

func tapOnionNodes(relays ...*Node) *onionSightings {
	seen := &onionSightings{byNode: make(map[string][]onionTapEvent)}
	for _, relay := range relays {
		id := onionID(relay)
		relay.onion.setTap(func(event onionTapEvent) {
			seen.mu.Lock()
			seen.byNode[id] = append(seen.byNode[id], event)
			seen.mu.Unlock()
		})
	}
	return seen
}

// knows reports whether anything a relay saw names peer: as the link it came
// from or went to, or anywhere in the layer it peeled.
func (e onionTapEvent) knows(peer *Node) bool {
	pub := peer.PublicKey()
	id := hex.EncodeToString(pub[:])
	if e.prev == id || e.next == id {
		return true
	}
	return bytes.Contains(e.peeled, pub[:]) || bytes.Contains(e.peeled, []byte(id))
}

// carriesOnlyThePacket returns what remains besides the packet and reports whether the envelope a relay received holds
// nothing beyond its type, its per-link id and the Sphinx packet: no sender
// id, relay source, trace or any other field that could name an end.
func (e onionTapEvent) carriesOnlyThePacket() (gossip.Envelope, bool) {
	rest := e.env
	rest.Type, rest.RequestID, rest.Payload = "", "", nil
	return rest, reflect.DeepEqual(rest, gossip.Envelope{})
}

func TestNoOnionRelayLearnsBothSenderAndTarget(t *testing.T) {
	for _, relays := range []int{2, 3} {
		t.Run(strconv.Itoa(relays)+"-relays", func(t *testing.T) {
			assertNoRelayLearnsBothEnds(t, relays)
		})
	}
}

func assertNoRelayLearnsBothEnds(t *testing.T, relays int) {
	sender, hops, target := onionChain(t, relays)
	seen := tapOnionNodes(hops...)
	sink := sinkPackets(target)
	if err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: relays}, 10*time.Second); err != nil {
		t.Fatalf("OpenOnionRoute over %d relays: %v", relays, err)
	}
	if err := sender.SendOnion(onionID(target), []byte("who sent this")); err != nil {
		t.Fatalf("SendOnion: %v", err)
	}
	sink.waitFor(t, 1)

	seen.mu.Lock()
	for _, hop := range hops {
		events := seen.byNode[onionID(hop)]
		if len(events) == 0 {
			t.Fatalf("relay %s never saw the packet: the route skipped it", onionID(hop)[:8])
		}
		for _, event := range events {
			if event.knows(sender) && event.knows(target) {
				t.Fatalf("a relay on a %d-relay route saw both the sender and the target", relays)
			}
			if rest, only := event.carriesOnlyThePacket(); !only {
				t.Fatalf("a relay received an onion envelope with more than the packet: %+v", rest)
			}
			if bytes.Contains(event.env.Payload, []byte("who sent this")) || bytes.Contains(event.peeled, []byte("who sent this")) {
				t.Fatal("a relay read the payload")
			}
		}
	}
	seen.mu.Unlock()
}
