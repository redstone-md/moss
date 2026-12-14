package mesh

import (
	"sort"

	"github.com/redstone-md/moss/internal/gossip"
)

// What a session is told as it opens is one burst, and the peer charges all
// of its announcements to one budget of announceBurst. The parts are sized
// here together so that the whole fits: this node's own announcement and the
// freshest of its catalog, its onion advert and the newest it knows, and its
// signed supernode status. An announcement past the budget is dropped by the
// peer unread, and the ones sent last are the ones lost.
const (
	// introductionCatalogCap bounds how much of the directory a joining peer
	// is handed in one shot. The introduction fires once per new session, but
	// on a 100-peer mesh the full catalog is a hundred announcements back to
	// back on the accept path — the join storm, paid by every node a newcomer
	// attaches to. Two DHigh worth of fresh contacts is enough to bootstrap
	// from (the joiner grafts and gossips for the rest); the cap turns the
	// storm into a bounded burst.
	introductionCatalogCap = 24

	// introductionAdvertCap bounds the onion adverts handed to a new peer
	// after this node's own.
	introductionAdvertCap = 24

	// introductionAnnouncements is the most announcements one introduction
	// carries: this node and its catalog, its advert and the others', and
	// its supernode status.
	introductionAnnouncements = 1 + introductionCatalogCap + 1 + introductionAdvertCap + 1
)

// The build breaks when a part grows past what a peer accepts in a burst.
const _ = uint(announceBurst - introductionAnnouncements)

// introduction is what one session is told as it opens, in the order sent.
type introduction struct {
	// catalog is this node's own announcement, then the freshest peers it
	// knows.
	catalog []gossip.Envelope
	// subscriptions says the peer is offered this node's channels next.
	subscriptions bool
	// adverts is this node's onion advert, then the relays', then the rest.
	adverts []gossip.Envelope
	// status is this node's signed supernode status, when it has one to give.
	status []gossip.Envelope
}

// announcements is how much of the peer's announce budget i spends.
func (i introduction) announcements() int {
	return len(i.catalog) + len(i.adverts) + len(i.status)
}

// introduce tells a peer whose session just opened what this node is and
// whom it knows.
func (n *Node) introduce(peer *peerConn) {
	if peer == nil {
		return
	}
	intro := n.introductionFor(peer)
	n.sendAll(peer, intro.catalog)
	if intro.subscriptions {
		n.announceLocalSubscriptionsToPeer(peer)
	}
	n.sendAll(peer, intro.adverts)
	n.sendAll(peer, intro.status)
}

func (n *Node) sendAll(peer *peerConn, envelopes []gossip.Envelope) {
	for _, env := range envelopes {
		n.sendOrEnqueue(peer, env)
	}
}

// introductionFor composes peer's introduction from what this node makes of
// it. A peer the catalog is shared with hears all of it. One scored below
// that floor, as the devices of a household behind one address are, hears no
// catalog and no channels, yet still this node's advert and the relays': a
// node needs relays to wait at and route through, and adverts carry no
// address. A graylisted peer hears no adverts either.
func (n *Node) introductionFor(peer *peerConn) introduction {
	var intro introduction
	shared := n.canSharePeerExchangeWithPeer(peer.id)
	if shared {
		intro.catalog = n.introductionCatalog(peer.id)
		intro.subscriptions = true
	}
	if !n.isPeerGraylisted(peer.id) {
		intro.adverts = n.introductionAdverts(peer.id, shared)
	}
	// Only a direct session is told the status, as before introductions
	// were composed here.
	if !peer.relayed {
		intro.status = n.introductionStatus()
	}
	return intro
}

// introductionCatalog is this node's announcement and the freshest of its
// catalog. A node holding back in a hidden room names nobody but itself.
func (n *Node) introductionCatalog(peerID string) []gossip.Envelope {
	catalog := []gossip.Envelope{n.peerAnnouncementEnvelope(n.localKnownPeer())}
	if n.restrained() {
		return catalog
	}
	n.mu.RLock()
	// Only peers the joiner can dial, and never the joiner itself: neither
	// may take a place under the cap from a contact it could use.
	known := make([]knownPeer, 0, len(n.knownPeers))
	for _, info := range n.knownPeers {
		if info.id != peerID && info.addr != "" {
			known = append(known, info)
		}
	}
	n.mu.RUnlock()
	// Freshest first — lastSeen desc, id as the tie-break — so a joiner gets
	// the contacts most likely to still be there rather than the first hundred
	// a map walk happened to yield.
	sort.Slice(known, func(i, j int) bool {
		if !known[i].lastSeen.Equal(known[j].lastSeen) {
			return known[i].lastSeen.After(known[j].lastSeen)
		}
		return known[i].id < known[j].id
	})
	if len(known) > introductionCatalogCap {
		known = known[:introductionCatalogCap]
	}
	for _, info := range known {
		catalog = append(catalog, n.peerAnnouncementEnvelope(info))
	}
	return catalog
}

// introductionAdverts is this node's onion advert and the newest it knows.
// Relays come first and the rest fill what room they leave: the clients
// that join after a relay must not push it out, since a node hears of a
// relay only when one of its sessions opens or the relay changes its
// consent. The rest go only to a peer the catalog is shared with.
func (n *Node) introductionAdverts(peerID string, shared bool) []gossip.Envelope {
	directory := n.onion.directory
	// The peer's own advert takes no place under the cap.
	relays := func(advert onionAdvert) bool { return advert.Relay && advert.peerID != peerID }
	rest := func(advert onionAdvert) bool { return !advert.Relay && advert.peerID != peerID }
	known := directory.newest(introductionAdvertCap, relays)
	if room := introductionAdvertCap - len(known); room > 0 && shared {
		known = append(known, directory.newest(room, rest)...)
	}
	adverts := []gossip.Envelope{n.onion.localAdvert().envelope()}
	for _, advert := range known {
		adverts = append(adverts, advert.envelope())
	}
	return adverts
}

// introductionStatus tells a peer that just joined what this node is,
// immediately.
//
// Capabilities are never taken from a plain peer-announce — deliberately, since
// anyone could claim them — so a peer learns we are publicly reachable only from
// a signed SupernodeAnnounce. refreshSupernodeStatus emits one on a status
// CHANGE, and reannounceSupernodeStatus re-broadcasts periodically; a peer that
// joins in between waits for the next tick to find out what it is attached to.
//
// The overlay makes that wait expensive: only a peer known to be publicly
// reachable becomes a routing contact, so until this lands the joiner has an
// empty table — nobody to look up through and nobody to publish to, and since
// publishing needs the same table a lookup does, the layer cannot bootstrap at
// all. Sending it on join costs one envelope and removes the wait.
func (n *Node) introductionStatus() []gossip.Envelope {
	info := n.localKnownPeer()
	if info.id == "" || info.addr == "" || !info.relayCapable {
		return nil // nothing trustworthy to say yet
	}
	return []gossip.Envelope{n.signSupernodeEnvelope(gossip.Envelope{
		Type:                   gossip.TypeSupernodeAnnounce,
		AdvertisedPeerID:       info.id,
		AdvertisedAddr:         info.addr,
		AdvertisedNATType:      string(info.natType),
		AdvertisedReachable:    info.publicReachable,
		AdvertisedRelayCapable: true,
	})}
}
