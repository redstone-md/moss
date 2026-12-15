package mesh

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
)

// advertised lists whom envelopes name, in order.
func advertised(envelopes []gossip.Envelope) []string {
	ids := make([]string, 0, len(envelopes))
	for _, env := range envelopes {
		ids = append(ids, env.AdvertisedPeerID)
	}
	return ids
}

// fillCatalog gives node count known peers, peer-00 the freshest.
func fillCatalog(node *Node, count int) {
	now := time.Now()
	node.mu.Lock()
	defer node.mu.Unlock()
	for i := range count {
		id := fmt.Sprintf("peer-%02d", i)
		node.knownPeers[id] = knownPeer{
			id:       id,
			addr:     fmt.Sprintf("198.51.100.%d:41000", 10+i),
			lastSeen: now.Add(-time.Duration(i) * time.Minute),
		}
	}
}

// fillDirectory gives node count relay adverts and count client adverts,
// each client learned after the relay of its number.
func fillDirectory(node *Node, count int) {
	for i := range count {
		id := strconv.Itoa(i)
		node.onion.directory.learn(onionAdvert{OnionAdvert: gossip.OnionAdvert{Relay: true}, peerID: "relay-" + id, issued: 1}, nil)
		node.onion.directory.learn(onionAdvert{peerID: "client-" + id, issued: 1}, nil)
	}
}

func introducingNode(t *testing.T, relay bool) *Node {
	t.Helper()
	cfg := isolatedTestConfig("introduction-" + t.Name())
	cfg.OnionRelay = OnionRelayConfig{Enabled: relay}
	node, err := NewNode("mesh-introduction", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

// A joiner is handed a bounded slice of the directory, not the whole
// catalog. On a 100-peer mesh the full catalog is a hundred announcements
// fired back to back on the accept path — the join storm, paid by every
// node a newcomer attaches to. The cap keeps a joiner's bootstrap (it grafts
// and gossips for the rest) while turning the storm into a bounded burst.
func TestIntroductionNamesThisNodeThenTheFreshestOfItsCatalog(t *testing.T) {
	node := introducingNode(t, false)
	fillCatalog(node, introductionCatalogCap+8)

	intro := node.introductionFor(&peerConn{id: "joiner"})

	names := advertised(intro.catalog)
	if len(names) != 1+introductionCatalogCap {
		t.Fatalf("catalog names %d peers, want this node and %d more", len(names), introductionCatalogCap)
	}
	if names[0] != node.localPeerID() {
		t.Fatalf("catalog opens with %q, want this node", names[0])
	}
	for i, name := range names[1:] {
		if want := fmt.Sprintf("peer-%02d", i); name != want {
			t.Fatalf("catalog entry %d is %q, want %q: freshest first", i, name, want)
		}
	}
	if !intro.subscriptions {
		t.Fatal("a peer the catalog is shared with was not offered this node's channels")
	}
}

func TestIntroductionLeavesThePeerItselfOutOfTheCatalog(t *testing.T) {
	node := introducingNode(t, false)
	fillCatalog(node, 3)

	intro := node.introductionFor(&peerConn{id: "peer-01"})

	for _, name := range advertised(intro.catalog) {
		if name == "peer-01" {
			t.Fatal("the catalog told a peer of itself")
		}
	}
	if got := len(intro.catalog); got != 3 {
		t.Fatalf("catalog names %d peers, want this node and the 2 others", got)
	}
}

// A household's devices share one public IP, so a relay scores all but the
// first below the peer-exchange floor. Each still hears the relay's own
// advert and the other relays' it knows, or it could not wait at or route
// through them; the rest of the introduction stays under the catalog's
// policy.
func TestIntroductionTellsEveryPeerButAGraylistedOneWhereToRelay(t *testing.T) {
	cases := []struct {
		name    string
		score   func(*Node, string)
		catalog int
		adverts []string
	}{
		{"trusted", func(*Node, string) {}, 2, []string{"relay-b", "relay-a", "client"}},
		{"colocated", func(n *Node, id string) { n.scoring.ApplyIPColocationPenalty(id, 2) }, 0, []string{"relay-b", "relay-a"}},
		{"graylisted", func(n *Node, id string) { n.scoring.SetApplicationScore(id, 2*gossip.GraylistThreshold) }, 0, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			relay := introducingNode(t, true)
			fillCatalog(relay, 1)
			relay.onion.directory.learn(onionAdvert{peerID: "client", issued: 1}, nil)
			for _, id := range []string{"relay-a", "relay-b"} {
				relay.onion.directory.learn(onionAdvert{OnionAdvert: gossip.OnionAdvert{Relay: true}, peerID: id, issued: 1}, nil)
			}
			device := &peerConn{id: "device"}
			c.score(relay, device.id)

			intro := relay.introductionFor(device)

			if got := len(intro.catalog); got != c.catalog {
				t.Fatalf("catalog names %d peers, want %d", got, c.catalog)
			}
			if intro.subscriptions != (c.catalog > 0) {
				t.Fatalf("channels offered = %v beside a catalog of %d", intro.subscriptions, c.catalog)
			}
			want := c.adverts
			if want != nil {
				want = append([]string{relay.localPeerID()}, want...)
			}
			if got := advertised(intro.adverts); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("adverts name %v, want %v", got, want)
			}
		})
	}
}

// A peer charges every announcement of a new session to one budget of
// announceBurst and drops what comes past it. With a full catalog and a
// full directory the introduction must still fit, relays ahead of the
// clients learned after them.
func TestIntroductionStaysWithinTheAnnounceBudgetOfANewSession(t *testing.T) {
	node := introducingNode(t, true)
	fillCatalog(node, 2*introductionCatalogCap)
	fillDirectory(node, 2*introductionAdvertCap)

	intro := node.introductionFor(&peerConn{id: "device"})

	if got := len(intro.catalog); got != 1+introductionCatalogCap {
		t.Fatalf("catalog names %d peers, want %d", got, 1+introductionCatalogCap)
	}
	adverts := advertised(intro.adverts)
	if len(adverts) != 1+introductionAdvertCap {
		t.Fatalf("introduction carries %d adverts, want %d", len(adverts), 1+introductionAdvertCap)
	}
	for i, name := range adverts[1:] {
		if want := "relay-" + strconv.Itoa(2*introductionAdvertCap-1-i); name != want {
			t.Fatalf("advert %d is %q, want %q: the newest relays, ahead of every client", i, name, want)
		}
	}
	if got := intro.announcements(); got > announceBurst || got > introductionAnnouncements {
		t.Fatalf("introduction spends %d announcements, past the budget of %d", got, announceBurst)
	}
}

// What is composed is what is sent: a session receives each envelope of its
// introduction once. The unstarted node sends synchronously, so the count
// is exact.
func TestIntroduceSendsTheWholeIntroduction(t *testing.T) {
	node := introducingNode(t, true)
	fillCatalog(node, 2*introductionCatalogCap)
	fillDirectory(node, 2*introductionAdvertCap)
	recorded := newRecordedSession(t)
	device := &peerConn{id: "device", session: recorded.session}

	node.introduce(device)

	if got, want := recorded.writeCount(), node.introductionFor(device).announcements(); got != want || want == 0 {
		t.Fatalf("session received %d envelopes, want the %d of its introduction", got, want)
	}
}

// A peer known only through a relay has no address to hand on, and the
// joiner needs no word of itself. Neither takes a place in the catalog
// from a contact the joiner could dial.
func TestIntroductionFillsTheCatalogWithPeersTheJoinerCanDial(t *testing.T) {
	node := introducingNode(t, false)
	fillCatalog(node, introductionCatalogCap+1)
	now := time.Now()
	node.mu.Lock()
	for i := range introductionCatalogCap {
		id := "relayed-" + strconv.Itoa(i)
		node.knownPeers[id] = knownPeer{id: id, lastSeen: now.Add(time.Minute)}
	}
	node.mu.Unlock()

	intro := node.introductionFor(&peerConn{id: "peer-00"})

	names := advertised(intro.catalog)
	if len(names) != 1+introductionCatalogCap {
		t.Fatalf("catalog names %d peers, want this node and %d the joiner can dial", len(names), introductionCatalogCap)
	}
	for i, name := range names[1:] {
		if want := fmt.Sprintf("peer-%02d", i+1); name != want {
			t.Fatalf("catalog entry %d is %q, want %q", i, name, want)
		}
	}
}

// The joiner's own advert, when it is among the newest, takes no place
// from a relay the joiner has yet to hear of.
func TestIntroductionFillsTheAdvertsWithOnesTheJoinerLacks(t *testing.T) {
	node := introducingNode(t, true)
	fillDirectory(node, introductionAdvertCap)

	intro := node.introductionFor(&peerConn{id: "relay-" + strconv.Itoa(introductionAdvertCap-1)})

	adverts := advertised(intro.adverts)
	if len(adverts) != 1+introductionAdvertCap {
		t.Fatalf("introduction carries %d adverts, want %d", len(adverts), 1+introductionAdvertCap)
	}
	if last := adverts[len(adverts)-1]; last != "client-"+strconv.Itoa(introductionAdvertCap-1) {
		t.Fatalf("the place the joiner's own advert left went to %q, want the newest client", last)
	}
}
