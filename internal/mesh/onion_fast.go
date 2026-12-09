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
	"github.com/redstone-md/moss/internal/privacypass"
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
func fastRouteThrough(directory onionAdverts, relays []string, tokens [][]byte) (*fastRoute, error) {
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
	return a.Relay && len(keyID) > 0 && bytes.Equal(a.FastIssuer, keyID) && time.Now().Before(a.fastUntil)
}

// anchor reports whether the advert is a consenting relay the pinned
// authority certifies right now: an anchor, recognised by that certificate
// and never by address. A connected peer sends its own advert first, so an
// anchor is known right after the handshake.
func (a onionAdvert) anchor() bool {
	return a.Relay && time.Now().Before(a.fastUntil)
}

// anchorsWanted reports whether this node pins a fast relay authority and
// so keeps anchor sessions (anchorQuota).
func (n *Node) anchorsWanted() bool {
	return n.onion != nil && n.onion.fastAuthority != nil
}

func (n *Node) isAnchor(peerID string) bool {
	if !n.anchorsWanted() {
		return false
	}
	advert, ok := n.onion.directory.advert(peerID)
	return ok && advert.anchor()
}

// fastIssuerOf is the issuer a consenting relay's advert names, nil for
// none or a malformed one.
func fastIssuerOf(role *gossip.OnionAdvert) []byte {
	if !role.Relay || len(role.FastIssuer) != sha256.Size {
		return nil
	}
	return append([]byte(nil), role.FastIssuer...)
}

// fastIssuer is the issuer this node advertises it redeems: set only on a
// fast relay whose owner consents to relay.
func (s *onionState) fastIssuer(relay OnionRelayConfig) []byte {
	if !relay.Enabled || s.fast == nil {
		return nil
	}
	return s.fast.issuer.KeyID()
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
	// opening counts the passes whose tokens are being redeemed: they hold
	// a place in the table, so a full relay refuses before a token is spent.
	opening int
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

// redeem spends token and opens pass on it. A relay whose table is full
// refuses with onionReplyOverLimit before it touches the token.
func (f *fastRelay) redeem(pass [passSize]byte, token []byte) (refusal onionReply, ok bool) {
	if !f.reserve() {
		return onionReplyOverLimit, false
	}
	redeemed := f.issuer.Redeem(token, f.spent) == nil
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opening--
	if !redeemed {
		return onionReplyTokenRefused, false
	}
	f.passes[pass] = &fastPass{bucket: nat.NewTokenBucket(f.rate, f.rate), used: time.Now()}
	return 0, true
}

// reserve holds a place in the pass table, after forgetting idle passes,
// and reports whether one was free.
func (f *fastRelay) reserve() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	for id, open := range f.passes {
		if now.Sub(open.used) > fastPassIdle {
			delete(f.passes, id)
		}
	}
	if len(f.passes)+f.opening >= fastPassLimit {
		return false
	}
	f.opening++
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

// admit spends the token a probe carries on hop's pass, then charges the
// pass for size bytes. A relay that is not fast refuses every fast hop.
func (f *fastRelay) admit(hop onionHop, size int) (refusal onionReply, ok bool) {
	if f == nil {
		return onionReplyTokenRefused, false
	}
	if hop.token != nil {
		if refusal, ok := f.redeem(hop.pass, hop.token); !ok {
			return refusal, false
		}
	}
	known, withinLimit := f.charge(hop.pass, size)
	switch {
	case !known:
		return onionReplyTokenRefused, false
	case !withinLimit:
		return onionReplyOverLimit, false
	}
	return 0, true
}
