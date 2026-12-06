package mesh

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
	"github.com/redstone-md/moss/internal/onion"
	"github.com/redstone-md/moss/internal/privacypass"
)

// A fast relay's layer names the next hop and the route's pass there:
// onionFastHop || kind || next id || pass, and in the route's probe the
// token the pass is bought with after it. kind is fastHopNode or
// fastHopMailbox. Every relay gets a pass of its own, drawn at random, so
// passes on two links of a route have nothing in common.
const (
	onionFastHop   byte = 2
	fastHopNode    byte = 0
	fastHopMailbox byte = 1
	passSize            = 16
	fastHopSize         = 2 + 32 + passSize
)

// defaultFastPassKBPS is the budget of one tokened route at a fast relay:
// one direction of a call with full video, every packet costing a whole
// Sphinx packet: about 3 Mbit/s of media in 1200-byte packets.
const defaultFastPassKBPS = 1024

// A fast relay keeps at most fastPassLimit passes, and forgets one that
// carried nothing for fastPassIdle; a route whose pass is gone is refused
// and reopened by its sender.
const (
	fastPassLimit = 1024
	fastPassIdle  = 2 * time.Minute
)

// onionHop is what one relay's layer asks of it.
type onionHop struct {
	next    [32]byte
	mailbox bool
	fast    bool
	pass    [passSize]byte
	token   []byte
}

// parseOnionHop reads a relay layer: a next node id (32 bytes), a mailbox
// (onionMailboxHop || id), or a fast hop.
func parseOnionHop(payload []byte) (onionHop, bool) {
	var hop onionHop
	switch {
	case len(payload) == 32:
		copy(hop.next[:], payload)
	case len(payload) == 33 && payload[0] == onionMailboxHop:
		copy(hop.next[:], payload[1:])
		hop.mailbox = true
	case len(payload) >= fastHopSize && payload[0] == onionFastHop && payload[1] <= fastHopMailbox:
		hop.fast, hop.mailbox = true, payload[1] == fastHopMailbox
		copy(hop.next[:], payload[2:34])
		copy(hop.pass[:], payload[34:fastHopSize])
		if len(payload) > fastHopSize {
			hop.token = payload[fastHopSize:]
		}
	default:
		return hop, false
	}
	return hop, true
}

// fastRoute is what a sender keeps of a route through fast relays: the
// tokens its probe spends and the pass each relay then knows it by.
type fastRoute struct {
	tokens [][]byte
	passes [][passSize]byte
}

func newFastRoute(tokens [][]byte) (*fastRoute, error) {
	route := &fastRoute{tokens: tokens, passes: make([][passSize]byte, len(tokens))}
	for i, token := range tokens {
		if len(token) != privacypass.TokenSize {
			return nil, fmt.Errorf("%w: token %d is %d bytes, not %d", ErrOnionNoRoute, i+1, len(token), privacypass.TokenSize)
		}
		if _, err := rand.Read(route.passes[i][:]); err != nil {
			return nil, err
		}
	}
	return route, nil
}

// fastRouteThrough prepares a route over relays that spends tokens, one per
// relay in order, when every relay advertises it redeems the tokens' issuer.
func fastRouteThrough(directory map[string]onionAdvert, relays []string, tokens [][]byte) (*fastRoute, error) {
	if len(tokens) != len(relays) {
		return nil, fmt.Errorf("%w: %d tokens for %d relays", ErrOnionNoRoute, len(tokens), len(relays))
	}
	for i, relay := range relays {
		if !directory[relay].fastFor(privacypass.TokenKeyID(tokens[i])) {
			return nil, fmt.Errorf("%w: relay %s is no fast relay for these tokens", ErrOnionNoRoute, shortPeerID(relay))
		}
	}
	return newFastRoute(tokens)
}

// tokensIssuer is the issuer key id every one of tokens carries, or nil
// when they are none or name different issuers.
func tokensIssuer(tokens [][]byte) []byte {
	if len(tokens) == 0 {
		return nil
	}
	issuer := privacypass.TokenKeyID(tokens[0])
	for _, token := range tokens[1:] {
		if !bytes.Equal(privacypass.TokenKeyID(token), issuer) {
			return nil
		}
	}
	return issuer
}

// fastFor reports whether the advert is a consenting relay that redeems
// tokens of the issuer keyID names, by a certificate of the pinned
// authority that has not expired. Without one a relay is plain, whatever
// it claims.
func (a onionAdvert) fastFor(keyID []byte) bool {
	return a.relay && len(keyID) > 0 && bytes.Equal(a.fastIssuer, keyID) && time.Now().Before(a.fastUntil)
}

// fastIssuerOf is the issuer a consenting relay's advert names, nil for
// none or a malformed one.
func fastIssuerOf(env gossip.Envelope) []byte {
	if !env.AdvertisedOnionRelay || len(env.AdvertisedOnionFastIssuer) != sha256.Size {
		return nil
	}
	return append([]byte(nil), env.AdvertisedOnionFastIssuer...)
}

// fastIssuer is the issuer this node advertises it redeems: set only on a
// fast relay whose owner consents to relay.
func (s *onionState) fastIssuer(relay OnionRelayConfig) []byte {
	if !relay.Enabled || s.fast == nil {
		return nil
	}
	return s.fast.issuer.KeyID()
}

// hop is the layer relay i reads: the next hop, and on a fast route the
// relay's pass, plus its token in the probe.
func (r *onionRoute) hop(i int, probe bool) []byte {
	last := i+1 == len(r.relays)
	next := r.target
	if !last {
		next = r.relays[i+1]
	}
	nextID := decodePeerID(next)
	if r.fast == nil {
		if r.mailbox && last {
			return append([]byte{onionMailboxHop}, nextID[:]...)
		}
		return nextID[:]
	}
	kind := fastHopNode
	if r.mailbox && last {
		kind = fastHopMailbox
	}
	hop := make([]byte, 0, fastHopSize+privacypass.TokenSize)
	hop = append(append(append(hop, onionFastHop, kind), nextID[:]...), r.fast.passes[i][:]...)
	if probe {
		hop = append(hop, r.fast.tokens[i]...)
	}
	return hop
}

// fastRelay is a fast relay's redemption state: the pinned issuer, the
// authority's certificate it advertises, the tokens spent here, and the
// passes they bought.
type fastRelay struct {
	issuer *privacypass.Issuer
	cert   []byte
	spent  *privacypass.SpentSet
	rate   int

	mu     sync.Mutex
	passes map[[passSize]byte]*fastPass
}

type fastPass struct {
	bucket *nat.TokenBucket
	used   time.Time
}

func newFastRelay(config *FastRelayConfig) (*fastRelay, error) {
	if config == nil {
		return nil, nil
	}
	kbps := config.PassKBPS
	if kbps <= 0 {
		kbps = defaultFastPassKBPS
	}
	if kbps*1024 < onionWireSize {
		return nil, fmt.Errorf("fast relay pass_kbps %d carries less than one onion packet a second", kbps)
	}
	key, err := base64.StdEncoding.DecodeString(config.IssuerKey)
	if err != nil {
		return nil, errors.New("fast relay issuer key is not base64")
	}
	issuer, err := privacypass.NewIssuer(key, config.IssuerName)
	if err != nil {
		return nil, err
	}
	cert, err := parseFastCertificate(config.Certificate)
	if err != nil {
		return nil, err
	}
	spent, err := privacypass.OpenSpentSet(config.SpentPath)
	if err != nil {
		return nil, err
	}
	return &fastRelay{issuer: issuer, cert: cert, spent: spent, rate: kbps * 1024, passes: make(map[[passSize]byte]*fastPass)}, nil
}

// redeem spends token and opens pass on it.
func (f *fastRelay) redeem(pass [passSize]byte, token []byte) bool {
	if f.issuer.Redeem(token, f.spent) != nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	for id, open := range f.passes {
		if now.Sub(open.used) > fastPassIdle {
			delete(f.passes, id)
		}
	}
	if len(f.passes) >= fastPassLimit {
		return false
	}
	f.passes[pass] = &fastPass{bucket: nat.NewTokenBucket(f.rate, f.rate), used: now}
	return true
}

// charge takes size bytes from pass's budget: known says whether the relay
// holds the pass at all.
func (f *fastRelay) charge(pass [passSize]byte, size int) (known, withinLimit bool) {
	f.mu.Lock()
	open := f.passes[pass]
	if open != nil {
		open.used = time.Now()
	}
	f.mu.Unlock()
	if open == nil {
		return false, false
	}
	return true, open.bucket.Allow(size)
}

// admitFastForward checks a fast hop: the owner's consent, the token in a
// probe, and the pass's own budget, which the relay's shared budget never
// pays for. It answers the previous hop when it refuses.
func (n *Node) admitFastForward(prev *peerConn, prevLeg string, hop onionHop, peeled onion.Peeled) bool {
	fast := n.onion.fast
	code := onionReplyTokenRefused
	switch {
	case !n.onion.relayConfig().Enabled:
		code = onionReplyRefused
	case fast == nil:
	case hop.token != nil && !fast.redeem(hop.pass, hop.token):
	default:
		known, withinLimit := fast.charge(hop.pass, len(peeled.Next))
		if known && withinLimit {
			return true
		}
		if known {
			code = onionReplyOverLimit
		}
	}
	n.replyOnion(prev, prevLeg, peeled.Return, code)
	return false
}
