package mesh

import (
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"fmt"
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

// onionAdvertSnapshotCap bounds the adverts handed to a new peer at once.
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
// its fast claim.
func onionAdvertFromEnvelope(env gossip.Envelope, authority ed25519.PublicKey) (onionAdvert, bool) {
	role := env.OnionAdvert
	if role == nil || !onion.ValidPublic(role.Key) || len(role.Operator) > onionOperatorLimit || len(role.FastCert) > fastCertSize {
		return onionAdvert{}, false
	}
	publicKey, err := hex.DecodeString(env.AdvertisedPeerID)
	if err != nil {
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

// onionDirectory holds the freshest advert per peer, oldest learned first
// out once full.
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
	if !known {
		if len(d.order) >= onionDirectoryLimit {
			delete(d.adverts, d.order[0])
			d.order = d.order[1:]
		}
		d.order = append(d.order, advert.peerID)
	}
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

// newest returns up to limit adverts, most recently issued first.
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

// consentingRelays lists the consenting relays in directory other than
// this node and those skip names, relays this node holds a session with
// first, each group shuffled: such a relay learns nothing new from this
// node's address.
func (n *Node) consentingRelays(directory map[string]onionAdvert, skip func(id string, advert onionAdvert) bool) []string {
	var connected, others []string
	for id, advert := range directory {
		switch {
		case !advert.Relay || id == n.localPeerID() || skip(id, advert):
		case n.directPeerConnected(id):
			connected = append(connected, id)
		default:
			others = append(others, id)
		}
	}
	shuffleIDs(connected)
	shuffleIDs(others)
	return slices.Concat(connected, others)
}

// pickMiddleRelays draws count consenting relays that are neither this node
// nor one of taken, with distinct set of no operator already on the route or
// drawn before, and with fastIssuer set only fast relays for its tokens.
func (n *Node) pickMiddleRelays(directory map[string]onionAdvert, count int, taken []string, distinct bool, fastIssuer []byte) ([]string, error) {
	if count == 0 {
		return nil, nil
	}
	operators := map[string]bool{}
	for _, id := range taken {
		operators[operatorIn(directory, id)] = true
	}
	var candidates []string
	for id, advert := range directory {
		if advert.Relay && (fastIssuer == nil || advert.fastFor(fastIssuer)) && id != n.localPeerID() && !slices.Contains(taken, id) {
			candidates = append(candidates, id)
		}
	}
	shuffleIDs(candidates)
	var picked []string
	for _, id := range candidates {
		operator := directory[id].operatorOf()
		if distinct && operators[operator] {
			continue
		}
		operators[operator] = true
		if picked = append(picked, id); len(picked) == count {
			return picked, nil
		}
	}
	return nil, fmt.Errorf("%w: %d more consenting relays needed, %d qualify", ErrOnionNoRoute, count, len(picked))
}

// checkDistinctOperators refuses a route on which two of ids share an
// operator.
func checkDistinctOperators(directory map[string]onionAdvert, ids []string) error {
	seen := make(map[string]string, len(ids))
	for _, id := range ids {
		operator := operatorIn(directory, id)
		if other, taken := seen[operator]; taken {
			return fmt.Errorf("%w: %s and %s share an operator", ErrOnionNoRoute, shortPeerID(other), shortPeerID(id))
		}
		seen[operator] = id
	}
	return nil
}

func shuffleIDs(ids []string) {
	rand.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
}

// operatorIn names who runs id by its advert, or id itself when unknown.
func operatorIn(directory map[string]onionAdvert, id string) string {
	if advert, ok := directory[id]; ok {
		return advert.operatorOf()
	}
	return onionAdvert{peerID: id}.operatorOf()
}
