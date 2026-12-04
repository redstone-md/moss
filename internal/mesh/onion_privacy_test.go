package mesh

import (
	"bytes"
	"encoding/hex"
	"strconv"
	"sync"
	"testing"
	"time"
)

// onionSightings collects everything relays saw while forwarding.
type onionSightings struct {
	mu     sync.Mutex
	byNode map[string][]onionTapEvent
}

func tapRelays(relays ...*Node) *onionSightings {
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
// from or went to, or anywhere in the bytes it received or peeled.
func (e onionTapEvent) knows(peer *Node) bool {
	pub := peer.PublicKey()
	id := hex.EncodeToString(pub[:])
	if e.prev == id || e.next == id {
		return true
	}
	for _, blob := range [][]byte{e.wire, e.peeled} {
		if bytes.Contains(blob, pub[:]) || bytes.Contains(blob, []byte(id)) {
			return true
		}
	}
	return false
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
	seen := tapRelays(hops...)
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
			if bytes.Contains(event.wire, []byte("who sent this")) || bytes.Contains(event.peeled, []byte("who sent this")) {
				t.Fatal("a relay read the payload")
			}
		}
	}
	seen.mu.Unlock()
}
