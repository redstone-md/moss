package mesh

import (
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"time"

	mcrypto "github.com/redstone-md/moss/internal/crypto"
	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/onion"
)

// onionDirectoryLimit bounds how many peers' onion adverts a node keeps.
const onionDirectoryLimit = 4096

// onionAdvertSnapshotCap bounds the relay adverts handed to a new peer at
// once, and apart from them the other adverts.
const onionAdvertSnapshotCap = 24

// onionAdvert is a peer's signed statement of its onion role, the
// gossip.OnionAdvert it floods: the key senders seal its layer for, whether
// its owner consents to relay, which token issuer it redeems as a fast relay
// and the certificate saying so, and who operates it. It travels as its own
// gossip.TypeOnionAdvert envelope, apart from peer announcements, and
// carries no address.
type onionAdvert struct {
	gossip.OnionAdvert
	peerID    string
	issued    uint64
	signature []byte
	// fastUntil is how long the authority this node pins vouches for the
	// advert's fast claim, zero when it does not. A client trusts the claim
	// only for tokens of the issuer the advert names; nodes pass the
	// certificate on untouched.
	fastUntil time.Time
}

// onionOperatorLimit bounds the operator name an advert may carry.
const onionOperatorLimit = 64

// signedPayload is what the advertised peer signs: every field of its role
// under the v5 label, then the issue time.
func (a onionAdvert) signedPayload() []byte {
	payload := make([]byte, 0, 128)
	payload = append(payload, "moss-onion-advert/v5\x00"...)
	payload = append(payload, a.peerID...)
	payload = append(payload, 0)
	payload = append(payload, a.Key...)
	payload = append(payload, 0)
	payload = strconv.AppendBool(payload, a.Relay)
	payload = append(payload, 0)
	payload = hex.AppendEncode(payload, a.FastIssuer)
	payload = append(payload, 0)
	payload = hex.AppendEncode(payload, a.FastCert)
	payload = append(payload, 0)
	payload = append(payload, a.Operator...)
	payload = append(payload, 0)
	return binary.BigEndian.AppendUint64(payload, a.issued)
}

// operatorOf names who runs the advertised node: its declared operator, or
// the node itself when it declares none.
func (a onionAdvert) operatorOf() string {
	if a.Operator == "" {
		return "node:" + a.peerID
	}
	return a.Operator
}

func (a onionAdvert) envelope() gossip.Envelope {
	role := a.OnionAdvert
	return gossip.Envelope{
		Type:             gossip.TypeOnionAdvert,
		AdvertisedPeerID: a.peerID,
		OnionAdvert:      &role,
		Sequence:         a.issued,
		Signature:        a.signature,
	}
}

// onionAdvertFromEnvelope returns the advert env carries when its signature
// by the advertised peer checks out, with how long authority vouches for
// its fast claim. The peer id must be in the lowercase hex every node
// writes: another spelling of the same key would otherwise sit in the
// directory as a relay of its own that no route can reach.
func onionAdvertFromEnvelope(env gossip.Envelope, authority ed25519.PublicKey) (onionAdvert, bool) {
	role := env.OnionAdvert
	if role == nil || !onion.ValidPublic(role.Key) || len(role.Operator) > onionOperatorLimit || len(role.FastCert) > fastCertSize {
		return onionAdvert{}, false
	}
	publicKey, err := hex.DecodeString(env.AdvertisedPeerID)
	if err != nil || hex.EncodeToString(publicKey) != env.AdvertisedPeerID {
		return onionAdvert{}, false
	}
	advert := onionAdvert{OnionAdvert: *role, peerID: env.AdvertisedPeerID, issued: env.Sequence, signature: env.Signature}
	if !mcrypto.Verify(publicKey, advert.signedPayload(), advert.signature) {
		return onionAdvert{}, false
	}
	advert.FastIssuer = fastIssuerOf(role)
	advert.fastUntil = fastCertifiedUntil(authority, advert)
	return advert, true
}

// onionDirectory holds the freshest advert per peer. order runs from the
// least to the most recently learned or refreshed peer; the least recent
// goes first once the directory is full.
type onionDirectory struct {
	mu      sync.Mutex
	adverts map[string]onionAdvert
	order   []string
}

func newOnionDirectory() *onionDirectory {
	return &onionDirectory{adverts: make(map[string]onionAdvert)}
}

// learn stores advert when it is newer than what the directory holds and
// reports whether it did. Comparing issue times signed by the same peer makes
// a replayed older advert a no-op.
func (d *onionDirectory) learn(advert onionAdvert, held map[string]bool) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	current, known := d.adverts[advert.peerID]
	if known && advert.issued <= current.issued {
		return false
	}
	if known {
		d.order = slices.DeleteFunc(d.order, func(id string) bool { return id == advert.peerID })
	} else if len(d.order) >= onionDirectoryLimit {
		d.evict(held)
	}
	d.order = append(d.order, advert.peerID)
	d.adverts[advert.peerID] = advert
	return true
}

// evict drops the least recent advert of a peer not in held, the peers this
// node holds a session with, so a flood of fresh adverts cannot push out
// the relays it reaches; the least recent of all when it holds them all.
func (d *onionDirectory) evict(held map[string]bool) {
	victim := 0
	if i := slices.IndexFunc(d.order, func(id string) bool { return !held[id] }); i >= 0 {
		victim = i
	}
	delete(d.adverts, d.order[victim])
	d.order = slices.Delete(d.order, victim, victim+1)
}

// full reports whether learning a new peer's advert evicts another.
func (d *onionDirectory) full() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.order) >= onionDirectoryLimit
}

// advert is the advert the directory holds for id.
func (d *onionDirectory) advert(id string) (onionAdvert, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	advert, ok := d.adverts[id]
	return advert, ok
}

// onionAdverts is a snapshot of the directory: the adverts it held, by peer
// id. Routes are built from one snapshot, so every choice sees the same
// adverts.
type onionAdverts map[string]onionAdvert

func (d *onionDirectory) snapshot() onionAdverts {
	d.mu.Lock()
	defer d.mu.Unlock()
	entries := make(onionAdverts, len(d.adverts))
	for id, advert := range d.adverts {
		entries[id] = advert
	}
	return entries
}

// newest returns up to limit adverts that keep accepts, most recently
// learned or refreshed first.
func (d *onionDirectory) newest(limit int, keep func(onionAdvert) bool) []onionAdvert {
	d.mu.Lock()
	defer d.mu.Unlock()
	adverts := make([]onionAdvert, 0, min(limit, len(d.order)))
	for i := len(d.order) - 1; i >= 0 && len(adverts) < limit; i-- {
		if advert := d.adverts[d.order[i]]; keep(advert) {
			adverts = append(adverts, advert)
		}
	}
	return adverts
}

// signOnionAdvert states this node's current key, consent, fast role and
// operator, issued now. A relay is fast only while its owner consents.
func (n *Node) signOnionAdvert(relay OnionRelayConfig) onionAdvert {
	advert := onionAdvert{
		OnionAdvert: gossip.OnionAdvert{
			Key:        n.onion.key.Public(),
			Relay:      relay.Enabled,
			FastIssuer: n.onion.fastIssuer(relay),
			Operator:   relay.Operator,
		},
		peerID: n.localPeerID(),
		issued: uint64(time.Now().UnixNano()),
	}
	if advert.FastIssuer != nil {
		advert.FastCert = n.onion.fast.cert
	}
	advert.signature = n.identity.Sign(advert.signedPayload())
	return advert
}

// handleOnionAdvert learns a peer's advert and passes it on when it is news.
func (n *Node) handleOnionAdvert(peer *peerConn, env gossip.Envelope) {
	advert, ok := onionAdvertFromEnvelope(env, n.onion.fastAuthority)
	if !ok || advert.peerID == n.localPeerID() || !n.learnOnionAdvert(advert) {
		return
	}
	exclude := ""
	if peer != nil {
		exclude = peer.id
	}
	n.floodOnionAdvert(advert, exclude)
}

// learnOnionAdvert stores advert and reports whether it was news. A full
// directory makes room with the advert of a peer this node holds no session
// with.
func (n *Node) learnOnionAdvert(advert onionAdvert) bool {
	var held map[string]bool
	if n.onion.directory.full() {
		n.mu.RLock()
		held = make(map[string]bool, len(n.peers))
		for id := range n.peers {
			held[id] = true
		}
		n.mu.RUnlock()
	}
	return n.onion.directory.learn(advert, held)
}

func (n *Node) floodOnionAdvert(advert onionAdvert, excludePeerID string) {
	key := n.localPeerID() + "|onion|" + advert.peerID
	n.sendToPeers(n.gossipTargets(key, excludePeerID, n.config.GossipSub.D), advert.envelope())
}

// sendOnionAdverts introduces a new peer to this node's advert and the
// freshest ones it knows. Devices of one household share an IP and score
// below the peer-exchange floor, yet each needs the relays to wait at and
// route through; adverts carry no address. So every peer but a graylisted
// one hears this node's advert and the relays', and only a peer the catalog
// is shared with hears the rest. Relays and the rest have a cap each: the
// clients that join after a relay must not push it out of the snapshot,
// since a node hears of a relay only when one of its sessions opens or the
// relay changes its consent.
func (n *Node) sendOnionAdverts(peer *peerConn) {
	if peer == nil || n.isPeerGraylisted(peer.id) {
		return
	}
	n.sendOrEnqueue(peer, n.onion.localAdvert().envelope())
	n.sendNewestAdverts(peer, func(advert onionAdvert) bool { return advert.Relay })
	if n.canSharePeerExchangeWithPeer(peer.id) {
		n.sendNewestAdverts(peer, func(advert onionAdvert) bool { return !advert.Relay })
	}
}

// sendNewestAdverts sends peer up to onionAdvertSnapshotCap of the freshest
// adverts keep accepts, but never its own.
func (n *Node) sendNewestAdverts(peer *peerConn, keep func(onionAdvert) bool) {
	for _, advert := range n.onion.directory.newest(onionAdvertSnapshotCap, keep) {
		if advert.peerID != peer.id {
			n.sendOrEnqueue(peer, advert.envelope())
		}
	}
}

// announceOnionAdvert re-signs this node's advert after a consent change and
// tells every peer.
func (n *Node) announceOnionAdvert() {
	advert := n.signOnionAdvert(n.onion.relayConfig())
	n.onion.setLocalAdvert(advert)
	n.broadcastToAll(advert.envelope(), "")
}

// relays lists, shuffled, the consenting relays skip does not name.
func (a onionAdverts) relays(skip func(id string, advert onionAdvert) bool) []string {
	var ids []string
	for id, advert := range a {
		if advert.Relay && !skip(id, advert) {
			ids = append(ids, id)
		}
	}
	shuffleIDs(ids)
	return ids
}

func shuffleIDs(ids []string) {
	rand.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
}

// operatorOf names who runs id by its advert, or id itself when unknown.
func (a onionAdverts) operatorOf(id string) string {
	if advert, ok := a[id]; ok {
		return advert.operatorOf()
	}
	return onionAdvert{peerID: id}.operatorOf()
}

// consentingRelays lists the consenting relays in directory other than
// this node and those skip names, in random order but relays this node
// holds a session with first: such a relay learns nothing new from this
// node's address.
func (n *Node) consentingRelays(directory onionAdverts, skip func(id string, advert onionAdvert) bool) []string {
	local := n.localPeerID()
	var connected, others []string
	for _, id := range directory.relays(func(id string, advert onionAdvert) bool { return id == local || skip(id, advert) }) {
		if n.directPeerConnected(id) {
			connected = append(connected, id)
		} else {
			others = append(others, id)
		}
	}
	return slices.Concat(connected, others)
}

// pickMiddleRelays draws count consenting relays other than this node and
// taken, the hops spread already holds, that spread keeps apart from every
// hop, and with fastIssuer set only fast relays for its tokens.
func (n *Node) pickMiddleRelays(spread *routeSpread, count int, taken []string, fastIssuer []byte) ([]string, error) {
	local := n.localPeerID()
	candidates := spread.directory.relays(func(id string, advert onionAdvert) bool {
		return id == local || slices.Contains(taken, id) || (fastIssuer != nil && !advert.fastFor(fastIssuer))
	})
	return spread.pick(candidates, count)
}
