package mesh

import (
	"encoding/binary"
	"encoding/hex"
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

// onionAdvertSnapshotCap bounds the adverts handed to a new peer at once.
const onionAdvertSnapshotCap = 24

// onionAdvert is a peer's signed statement of its onion role: the key senders
// seal its layer for, whether its owner consents to relay, which token
// issuer it redeems as a fast relay and the certificate saying so, who
// operates it, and when it said so. It travels as its own
// gossip.TypeOnionAdvert envelope, apart from peer announcements, and
// carries no address.
type onionAdvert struct {
	peerID string
	key    []byte
	relay  bool
	// fastIssuer is the key id of the token issuer a fast relay redeems,
	// nil for any other relay, and fastCert the authority's certificate of
	// it. A client trusts the claim only for tokens of that same key, and
	// only until fastUntil, which it reads from the certificate under the
	// authority it pins; nodes pass both on untouched.
	fastIssuer []byte
	fastCert   []byte
	fastUntil  time.Time
	operator   string
	issued     uint64
	signature  []byte
}

// onionOperatorLimit bounds the operator name an advert may carry.
const onionOperatorLimit = 64

func onionAdvertPayload(peerID string, key []byte, relay bool, fastIssuer, fastCert []byte, operator string, issued uint64) []byte {
	payload := make([]byte, 0, 128)
	payload = append(payload, "moss-onion-advert/v4\x00"...)
	payload = append(payload, peerID...)
	payload = append(payload, 0)
	payload = append(payload, key...)
	payload = append(payload, 0)
	payload = strconv.AppendBool(payload, relay)
	payload = append(payload, 0)
	payload = hex.AppendEncode(payload, fastIssuer)
	payload = append(payload, 0)
	payload = hex.AppendEncode(payload, fastCert)
	payload = append(payload, 0)
	payload = append(payload, operator...)
	payload = append(payload, 0)
	return binary.BigEndian.AppendUint64(payload, issued)
}

// operatorOf names who runs the advertised node: its declared operator, or
// the node itself when it declares none.
func (a onionAdvert) operatorOf() string {
	if a.operator == "" {
		return "node:" + a.peerID
	}
	return a.operator
}

func (a onionAdvert) envelope() gossip.Envelope {
	return gossip.Envelope{
		Type:                      gossip.TypeOnionAdvert,
		AdvertisedPeerID:          a.peerID,
		AdvertisedOnionKey:        a.key,
		AdvertisedOnionRelay:      a.relay,
		AdvertisedOnionFastIssuer: a.fastIssuer,
		AdvertisedOnionFastCert:   a.fastCert,
		AdvertisedOnionOperator:   a.operator,
		Sequence:                  a.issued,
		Signature:                 a.signature,
	}
}

// onionAdvertFromEnvelope returns the advert env carries when its signature
// by the advertised peer checks out. The peer id must be in the lowercase
// hex every node writes: another spelling of the same key would otherwise
// sit in the directory as a relay of its own that no route can reach.
func onionAdvertFromEnvelope(env gossip.Envelope) (onionAdvert, bool) {
	if !onion.ValidPublic(env.AdvertisedOnionKey) || len(env.AdvertisedOnionOperator) > onionOperatorLimit || len(env.AdvertisedOnionFastCert) > fastCertSize {
		return onionAdvert{}, false
	}
	publicKey, err := hex.DecodeString(env.AdvertisedPeerID)
	if err != nil || hex.EncodeToString(publicKey) != env.AdvertisedPeerID {
		return onionAdvert{}, false
	}
	payload := onionAdvertPayload(env.AdvertisedPeerID, env.AdvertisedOnionKey, env.AdvertisedOnionRelay, env.AdvertisedOnionFastIssuer, env.AdvertisedOnionFastCert, env.AdvertisedOnionOperator, env.Sequence)
	if !mcrypto.Verify(publicKey, payload, env.Signature) {
		return onionAdvert{}, false
	}
	return onionAdvert{
		peerID:     env.AdvertisedPeerID,
		key:        append([]byte(nil), env.AdvertisedOnionKey...),
		relay:      env.AdvertisedOnionRelay,
		fastIssuer: fastIssuerOf(env),
		fastCert:   append([]byte(nil), env.AdvertisedOnionFastCert...),
		operator:   env.AdvertisedOnionOperator,
		issued:     env.Sequence,
		signature:  append([]byte(nil), env.Signature...),
	}, true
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
func (d *onionDirectory) learn(advert onionAdvert) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	current, known := d.adverts[advert.peerID]
	if known && advert.issued <= current.issued {
		return false
	}
	if known {
		d.order = slices.DeleteFunc(d.order, func(id string) bool { return id == advert.peerID })
	} else if len(d.order) >= onionDirectoryLimit {
		delete(d.adverts, d.order[0])
		d.order = d.order[1:]
	}
	d.order = append(d.order, advert.peerID)
	d.adverts[advert.peerID] = advert
	return true
}

func (d *onionDirectory) snapshot() map[string]onionAdvert {
	d.mu.Lock()
	defer d.mu.Unlock()
	entries := make(map[string]onionAdvert, len(d.adverts))
	for id, advert := range d.adverts {
		entries[id] = advert
	}
	return entries
}

// newest returns up to limit adverts, most recently learned or refreshed
// first.
func (d *onionDirectory) newest(limit int) []onionAdvert {
	d.mu.Lock()
	defer d.mu.Unlock()
	adverts := make([]onionAdvert, 0, min(limit, len(d.order)))
	for i := len(d.order) - 1; i >= 0 && len(adverts) < limit; i-- {
		adverts = append(adverts, d.adverts[d.order[i]])
	}
	return adverts
}

// signOnionAdvert states this node's current key, consent, fast role and
// operator, issued now. A relay is fast only while its owner consents.
func (n *Node) signOnionAdvert(relay OnionRelayConfig) onionAdvert {
	advert := onionAdvert{
		peerID:     n.localPeerID(),
		key:        n.onion.key.Public(),
		relay:      relay.Enabled,
		fastIssuer: n.onion.fastIssuer(relay),
		operator:   relay.Operator,
		issued:     uint64(time.Now().UnixNano()),
	}
	if advert.fastIssuer != nil {
		advert.fastCert = n.onion.fast.cert
	}
	advert.signature = n.identity.Sign(onionAdvertPayload(advert.peerID, advert.key, advert.relay, advert.fastIssuer, advert.fastCert, advert.operator, advert.issued))
	return advert
}

// handleOnionAdvert learns a peer's advert, with how long the authority
// this node pins vouches for its fast claim, and passes it on when it is
// news.
func (n *Node) handleOnionAdvert(peer *peerConn, env gossip.Envelope) {
	advert, ok := onionAdvertFromEnvelope(env)
	if ok {
		advert.fastUntil = fastCertifiedUntil(n.onion.fastAuthority, advert)
	}
	if !ok || advert.peerID == n.localPeerID() || !n.onion.directory.learn(advert) {
		return
	}
	exclude := ""
	if peer != nil {
		exclude = peer.id
	}
	n.floodOnionAdvert(advert, exclude)
}

func (n *Node) floodOnionAdvert(advert onionAdvert, excludePeerID string) {
	key := n.localPeerID() + "|onion|" + advert.peerID
	n.sendToPeers(n.gossipTargets(key, excludePeerID, n.config.GossipSub.D), advert.envelope())
}

// sendOnionAdverts introduces a new peer to this node's advert and the
// freshest ones it knows, under the same policy as the peer catalog.
func (n *Node) sendOnionAdverts(peer *peerConn) {
	if peer == nil || !n.canSharePeerExchangeWithPeer(peer.id) {
		return
	}
	n.sendOrEnqueue(peer, n.onion.localAdvert().envelope())
	for _, advert := range n.onion.directory.newest(onionAdvertSnapshotCap) {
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
