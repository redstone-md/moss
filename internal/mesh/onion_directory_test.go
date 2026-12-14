package mesh

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

// signedAs is node's own advert re-signed under peerID, a spelling of
// node's id the caller picks.
func signedAs(node *Node, peerID string) onionAdvert {
	advert := node.onion.localAdvert()
	advert.peerID = peerID
	advert.signature = node.identity.Sign(advert.signedPayload())
	return advert
}

func TestOnionAdvertRefusesAnotherSpellingOfItsPeerID(t *testing.T) {
	node := newOnionNet(t).start(onionNodeSpec{relay: true})
	id := onionID(node)
	if _, ok := onionAdvertFromEnvelope(signedAs(node, id).envelope(), nil); !ok {
		t.Fatal("the advert under the node's own id was refused")
	}
	if _, ok := onionAdvertFromEnvelope(signedAs(node, strings.ToUpper(id)).envelope(), nil); ok {
		t.Fatal("an advert under an uppercase spelling of the id was accepted")
	}
}

func TestOnionDirectoryOffersARefreshedAdvertAmongTheNewest(t *testing.T) {
	directory := newOnionDirectory()
	directory.learn(onionAdvert{peerID: "refreshed", issued: 1}, nil)
	for i := range introductionAdvertCap {
		directory.learn(onionAdvert{peerID: "other-" + strconv.Itoa(i), issued: 1}, nil)
	}
	directory.learn(onionAdvert{peerID: "refreshed", issued: 2}, nil)

	newest := directory.newest(introductionAdvertCap, func(onionAdvert) bool { return true })
	if len(newest) == 0 || newest[0].peerID != "refreshed" || newest[0].issued != 2 {
		t.Fatalf("newest = %v, want the refreshed advert first", newest)
	}
}

func TestOnionRouteRefusesAHopCountOutOfRange(t *testing.T) {
	o := newOnionNet(t)
	sender, target := o.start(onionNodeSpec{}), o.start(onionNodeSpec{})
	sender.onion.directory.learn(target.onion.localAdvert(), nil)
	for _, hops := range []int{-1, MaxOnionRelays + 1} {
		err := sender.OpenOnionRoute(onionID(target), OnionRouteOptions{Hops: hops}, time.Second)
		if !errors.Is(err, ErrOnionNoRoute) {
			t.Fatalf("hops %d: err = %v, want ErrOnionNoRoute", hops, err)
		}
	}
}

func TestOnionRelayRefusesAnOperatorPeersWouldDrop(t *testing.T) {
	long := strings.Repeat("o", onionOperatorLimit+1)
	cfg := isolatedTestConfig("onion-" + t.Name())
	cfg.OnionRelay = OnionRelayConfig{Enabled: true, Operator: long}
	if _, err := NewNode("mesh-onion", nil, cfg); err == nil {
		t.Fatal("NewNode accepted an operator name peers would drop")
	}

	node := newOnionNet(t).start(onionNodeSpec{relay: true, operator: "ops"})
	if err := node.SetOnionRelay(OnionRelayConfig{Enabled: true, Operator: long}); err == nil {
		t.Fatal("SetOnionRelay accepted an operator name peers would drop")
	}
	if got := node.OnionRelay().Operator; got != "ops" {
		t.Fatalf("operator = %q after a refused change, want %q", got, "ops")
	}
}

// A node shares its catalog with a fresh peer, whose score starts at the
// floor. The clients it learned of since its relays must not fill the
// snapshot: without a relay a fresh node can neither wait at a rendezvous
// nor route to one, and it hears of no relay again until another session.
func TestOnionSnapshotHandsAFreshPeerRelaysBehindNewerClients(t *testing.T) {
	o := newOnionNet(t)
	cfg := isolatedTestConfig(o.network)
	cfg.OnionRelay = OnionRelayConfig{Enabled: true}
	relay, err := NewNode("mesh-onion", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	hub := o.start(onionNodeSpec{})
	hub.onion.directory.learn(relay.onion.localAdvert(), nil)
	for i := range 2 * introductionAdvertCap {
		hub.onion.directory.learn(onionAdvert{peerID: "client-" + strconv.Itoa(i), issued: 1}, nil)
	}

	fresh := o.start(onionNodeSpec{links: []*Node{hub}})

	waitForOnionKeys(t, fresh, relay)
}
