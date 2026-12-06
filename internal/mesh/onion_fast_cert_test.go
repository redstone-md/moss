package mesh

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	mcrypto "github.com/redstone-md/moss/internal/crypto"
	"github.com/redstone-md/moss/internal/gossip"
)

// newFastAuthority is the key an issuer certifies its fast relays with.
func newFastAuthority(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// pin is the authority key a client pins, as config carries it.
func (f *fastIssuer) pin() string {
	return base64.StdEncoding.EncodeToString(f.authority.Public().(ed25519.PublicKey))
}

// fastCertificate is authority's certificate that relay redeems tokens of
// the key keyID until expires, as the issuer's tooling writes it.
func fastCertificate(authority ed25519.PrivateKey, relay [32]byte, keyID []byte, expires time.Time) string {
	until := binary.BigEndian.AppendUint64(nil, uint64(expires.Unix()))
	signed := append(append(append([]byte("moss-fast-relay-cert/v1\x00"), relay[:]...), keyID...), until...)
	return base64.StdEncoding.EncodeToString(append(until, ed25519.Sign(authority, signed)...))
}

// certified is f's certificate for relay, valid for an hour.
func (f *fastIssuer) certified(relay [32]byte) string {
	return fastCertificate(f.authority, relay, f.keyID(), time.Now().Add(time.Hour))
}

// relaySpec is a consenting relay fast for f's tokens whose advert carries
// cert of its own node id.
func (f *fastIssuer) relaySpec(t *testing.T, cert func(relay [32]byte) string, links ...*Node) onionNodeSpec {
	t.Helper()
	identity, err := mcrypto.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	fast := f.config()
	fast.Certificate = cert(identity.PublicKey())
	return onionNodeSpec{relay: true, identity: identity, fast: fast, links: links}
}

func TestOnlyARelayItsIssuerCertifiedCountsAsFast(t *testing.T) {
	issuer, other := newFastIssuer(t), newFastIssuer(t)
	hour := time.Now().Add(time.Hour)
	o := newOnionNet(t)
	goodSpec := issuer.relaySpec(t, issuer.certified)
	good := o.start(goodSpec)
	forged := map[string]func(relay [32]byte) string{
		"no certificate":              func([32]byte) string { return "" },
		"another relay's certificate": func([32]byte) string { return issuer.certified(goodSpec.identity.PublicKey()) },
		"another authority's": func(r [32]byte) string {
			return fastCertificate(other.authority, r, issuer.keyID(), hour)
		},
		"one for another token key": func(r [32]byte) string {
			return fastCertificate(issuer.authority, r, other.keyID(), hour)
		},
		"an expired one": func(r [32]byte) string {
			return fastCertificate(issuer.authority, r, issuer.keyID(), time.Now().Add(-time.Minute))
		},
	}
	relays := map[string]*Node{}
	all := []*Node{good}
	for name, cert := range forged {
		relays[name] = o.start(issuer.relaySpec(t, cert, good))
		all = append(all, relays[name])
	}
	end := o.start(onionNodeSpec{maxPeers: len(all), links: all, authority: issuer.pin()})
	waitForOnionKeys(t, end, all...)

	if first := firstRelays(end, issuer.keyID(), 32); first[onionID(good)] != 32 {
		t.Fatalf("a relay without a valid certificate was preferred over the certified one: %v", first)
	}
	for name, relay := range relays {
		local := &onionRendezvous{address: rendezvousAddress{relay: onionID(relay)}}
		_, err := end.buildRendezvousRoute(local, rendezvousAddress{relay: onionID(good)}, OnionRouteOptions{Tokens: issuer.tokens(t, 2)})
		if !errors.Is(err, ErrOnionNoRoute) {
			t.Errorf("tokens were routed through a relay with %s: %v", name, err)
		}
	}
}

func TestTheAuthorityAndACertificateComeFromConfigJSON(t *testing.T) {
	issuer := newFastIssuer(t)
	relay := issuer.relaySpec(t, issuer.certified)
	raw, _ := json.Marshal(map[string]any{
		"onion_fast_authority": issuer.pin(),
		"onion_relay":          map[string]any{"enabled": true, "fast": relay.fast},
	})
	cfg := isolatedTestConfig("fast-cert-json")
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.OnionFastAuthority != issuer.pin() || cfg.OnionRelay.Fast.Certificate != relay.fast.Certificate {
		t.Fatalf("config JSON lost the authority or the certificate: %+v", cfg.OnionRelay.Fast)
	}
	if _, err := NewNodeWithIdentity("mesh-onion", nil, cfg, relay.identity); err != nil {
		t.Fatalf("a node with both did not build: %v", err)
	}
	cfg.OnionFastAuthority = "AAAA"
	if _, err := NewNode("mesh-onion", nil, cfg); err == nil {
		t.Fatal("a node built with an authority that is no Ed25519 key")
	}
}

// The issuer's tooling (mosh-wake src/fast-relay-cert.ts) wrote this one.
func TestACertificateTheIssuersToolingWroteVerifies(t *testing.T) {
	raw, err := os.ReadFile("testdata/mosh-wake-fast-cert.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Relay       string `json:"relay"`
		IssuerKeyID string `json:"issuer_key_id"`
		Expires     int64  `json:"expires_unix"`
		Authority   string `json:"authority"`
		Certificate string `json:"certificate"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	authority, err := parseFastAuthority(fixture.Authority)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := parseFastCertificate(fixture.Certificate)
	if err != nil {
		t.Fatal(err)
	}
	keyID, _ := hex.DecodeString(fixture.IssuerKeyID)
	advert := onionAdvert{OnionAdvert: gossip.OnionAdvert{Relay: true, FastIssuer: keyID, FastCert: cert}, peerID: fixture.Relay}
	if until := fastCertifiedUntil(authority, advert); until.Unix() != fixture.Expires {
		t.Fatalf("certified until %v, want %d", until, fixture.Expires)
	}
	advert.peerID = strings.Repeat("ab", 32)
	if until := fastCertifiedUntil(authority, advert); !until.IsZero() {
		t.Fatal("the certificate vouched for a relay it does not name")
	}
}

func TestAClientWithoutTheAuthorityPinTrustsNoFastRelay(t *testing.T) {
	issuer := newFastIssuer(t)
	o := newOnionNet(t)
	first := o.start(issuer.relaySpec(t, issuer.certified))
	second := o.start(issuer.relaySpec(t, issuer.certified, first))
	end := o.start(onionNodeSpec{maxPeers: 2, links: []*Node{first, second}})
	waitForOnionKeys(t, end, first, second)

	local := &onionRendezvous{address: rendezvousAddress{relay: onionID(first)}}
	_, err := end.buildRendezvousRoute(local, rendezvousAddress{relay: onionID(second)}, OnionRouteOptions{Tokens: issuer.tokens(t, 2)})
	if !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("a client that pins no authority sent tokens to certified relays: %v", err)
	}
}
