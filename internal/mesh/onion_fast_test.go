package mesh

import (
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/nat"
	"github.com/redstone-md/moss/internal/privacypass"
)

const fastIssuerName = "fast.test"

// fastIssuer stands in for the token issuer: a blind RSA signature unblinds
// to a plain RSASSA-PSS signature, so signing the token input directly
// yields exactly the token a client would hold. Its authority certifies the
// relays that redeem its tokens.
type fastIssuer struct {
	key       *rsa.PrivateKey
	encoded   []byte
	authority ed25519.PrivateKey
}

func newFastIssuer(t *testing.T) *fastIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return &fastIssuer{key: key, encoded: encodeIssuerKey(t, &key.PublicKey), authority: newFastAuthority(t)}
}

// encodeIssuerKey encodes key the way RFC 9578 §8.2.2 does, reusing the
// algorithm block of the RFC's own test vector.
func encodeIssuerKey(t *testing.T, key *rsa.PublicKey) []byte {
	t.Helper()
	raw, err := os.ReadFile("../privacypass/testdata/rfc9578-type2-vector.json")
	if err != nil {
		t.Fatal(err)
	}
	var vector struct {
		PKI string `json:"pkI"`
	}
	if err := json.Unmarshal(raw, &vector); err != nil {
		t.Fatal(err)
	}
	rfcKey, _ := hex.DecodeString(vector.PKI)
	pkcs1 := x509.MarshalPKCS1PublicKey(key)
	algorithm := rfcKey[:len(rfcKey)-len(pkcs1)-5]
	return append(append(append([]byte(nil), algorithm...), 0x03, 0x82, 0x01, 0x0f, 0x00), pkcs1...)
}

func (f *fastIssuer) config() *FastRelayConfig {
	return &FastRelayConfig{IssuerKey: base64.StdEncoding.EncodeToString(f.encoded), IssuerName: fastIssuerName}
}

func (f *fastIssuer) token(t *testing.T) []byte {
	t.Helper()
	input := binary.BigEndian.AppendUint16(nil, privacypass.TokenType)
	nonce := make([]byte, 32)
	_, _ = rand.Read(nonce)
	digest := privacypass.ChallengeDigest(fastIssuerName, nil, "")
	keyID := sha256.Sum256(f.encoded)
	input = append(append(append(input, nonce...), digest[:]...), keyID[:]...)
	hashed := sha512.Sum384(input)
	signature, err := rsa.SignPSS(rand.Reader, f.key, crypto.SHA384, hashed[:], &rsa.PSSOptions{SaltLength: 48, Hash: crypto.SHA384})
	if err != nil {
		t.Fatal(err)
	}
	return append(input, signature...)
}

func (f *fastIssuer) tokens(t *testing.T, count int) [][]byte {
	tokens := make([][]byte, count)
	for i := range tokens {
		tokens[i] = f.token(t)
	}
	return tokens
}

// fastNet is a caller and a callee each behind a fast relay of its own.
type fastNet struct {
	caller, callee           *Node
	callerRelay, calleeRelay *Node
	callerAddress            string
	calleeAddress            string
}

// fastBudget is what each relay of a fastNet forwards: its owner's limit
// for all onion traffic and one pass's budget inside it, both in KiB/s.
type fastBudget struct{ ownerKiB, passKiB int }

// roomyBudget lets a tokened route carry a call's full video.
var roomyBudget = fastBudget{ownerKiB: 4096, passKiB: defaultFastPassKBPS}

func newFastNet(t *testing.T, issuer *fastIssuer, budget fastBudget) fastNet {
	o := newOnionNet(t)
	var f fastNet
	relay := func(links ...*Node) *Node {
		spec := issuer.relaySpec(t, issuer.certified, links...)
		spec.limitKiB, spec.fast.PassKBPS = budget.ownerKiB, budget.passKiB
		return o.start(spec)
	}
	f.callerRelay = relay()
	f.calleeRelay = relay(f.callerRelay)
	f.caller = o.start(onionNodeSpec{maxPeers: 1, links: []*Node{f.callerRelay}, authority: issuer.pin()})
	f.callee = o.start(onionNodeSpec{maxPeers: 1, links: []*Node{f.calleeRelay}, authority: issuer.pin()})
	waitForOnionKeys(t, f.caller, f.callerRelay, f.calleeRelay)
	waitForOnionKeys(t, f.callee, f.callerRelay, f.calleeRelay)
	var err error
	if f.callerAddress, err = f.caller.OpenOnionRendezvous(OnionRendezvousOptions{}, 10*time.Second); err != nil {
		t.Fatalf("caller rendezvous: %v", err)
	}
	if f.calleeAddress, err = f.callee.OpenOnionRendezvous(OnionRendezvousOptions{Avoid: f.callerAddress}, 10*time.Second); err != nil {
		t.Fatalf("callee rendezvous: %v", err)
	}
	return f
}

func (f fastNet) callerRoute(tokens [][]byte) error {
	return f.caller.OpenOnionRendezvousRoute(f.callerAddress, f.calleeAddress, OnionRouteOptions{Tokens: tokens}, 10*time.Second)
}

func assertTokenRefusedAt(t *testing.T, err error, hop int) {
	t.Helper()
	var hopErr *OnionHopError
	if !errors.As(err, &hopErr) || hopErr.Reason != OnionRelayTokenRefused || hopErr.Hop != hop {
		t.Fatalf("got %v, want relay %d refusing the token", err, hop)
	}
}

func TestAFastRelayTakesATokenOnceAndRefusesItsReplay(t *testing.T) {
	issuer := newFastIssuer(t)
	f := newFastNet(t, issuer, roomyBudget)
	toCallee := sinkPackets(f.callee)
	tokens := issuer.tokens(t, 2)

	if err := f.callerRoute(tokens); err != nil {
		t.Fatalf("a route paying fresh tokens did not open: %v", err)
	}
	if err := f.caller.SendOnion(addressOf(t, f.calleeAddress).mailbox, []byte("fast hello")); err != nil {
		t.Fatalf("SendOnion over the tokened route: %v", err)
	}
	toCallee.waitFor(t, 1)

	assertTokenRefusedAt(t, f.callerRoute(tokens), 1)
	replayAtLast := [][]byte{issuer.token(t), tokens[1]}
	assertTokenRefusedAt(t, f.callerRoute(replayAtLast), 2)
}

func TestATokenOfAnotherIssuerOpensNoFastRoute(t *testing.T) {
	pinned := newFastIssuer(t)
	f := newFastNet(t, pinned, roomyBudget)
	if err := f.callerRoute(newFastIssuer(t).tokens(t, 2)); !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("another issuer's tokens were sent to relays that do not redeem them: %v", err)
	}
	// A token naming the pinned issuer but signed with another key gets as
	// far as the first relay, which refuses it.
	forger := &fastIssuer{key: newFastIssuer(t).key, encoded: pinned.encoded}
	assertTokenRefusedAt(t, f.callerRoute(forger.tokens(t, 2)), 1)
}

func TestATokenedRouteCarriesFullVideoWithinItsOwnersLimit(t *testing.T) {
	issuer := newFastIssuer(t)
	f := newFastNet(t, issuer, roomyBudget)
	toCallee := sinkPackets(f.callee)
	if err := f.callerRoute(issuer.tokens(t, 2)); err != nil {
		t.Fatalf("tokened route: %v", err)
	}
	sent, err := sendAtFullVideoRate(t, f, 1500*time.Millisecond)
	if err != nil {
		t.Fatalf("the tokened route stopped carrying packets: %v", err)
	}
	toCallee.waitFor(t, sent)
}

// The owner's limit caps everything a relay forwards, fast passes included,
// and a pass keeps its own budget inside it.
func TestAFastRelayHoldsATokenedRouteToBothBudgets(t *testing.T) {
	for name, budget := range map[string]fastBudget{
		"owner": {ownerKiB: 16, passKiB: defaultFastPassKBPS},
		"pass":  {ownerKiB: 4096, passKiB: 16},
	} {
		t.Run(name, func(t *testing.T) {
			issuer := newFastIssuer(t)
			f := newFastNet(t, issuer, budget)
			if err := f.callerRoute(issuer.tokens(t, 2)); err != nil {
				t.Fatalf("tokened route: %v", err)
			}
			_, err := sendAtFullVideoRate(t, f, 1500*time.Millisecond)
			var hopErr *OnionHopError
			if !errors.As(err, &hopErr) || hopErr.Reason != OnionRelayOverLimit {
				t.Fatalf("full video over a %s budget of 16 KiB/s returned %v", name, err)
			}
		})
	}
}

// fullVideoPacketsPerSecond is what Mosh paces a tokened call to: 900 kB/s
// of 2114-byte Sphinx packets.
const fullVideoPacketsPerSecond = 900_000 / onionWireSize

// sendAtFullVideoRate paces packets over the caller's route for span and
// answers how many it sent, or the failure a relay broke the route with.
func sendAtFullVideoRate(t *testing.T, f fastNet, span time.Duration) (int, error) {
	t.Helper()
	tick := time.NewTicker(time.Second / fullVideoPacketsPerSecond)
	defer tick.Stop()
	route, payload := addressOf(t, f.calleeAddress).mailbox, make([]byte, 1200)
	sent := 0
	for end := time.Now().Add(span); time.Now().Before(end); <-tick.C {
		if err := f.caller.SendOnion(route, payload); err != nil {
			return sent, err
		}
		sent++
	}
	time.Sleep(300 * time.Millisecond)
	return sent, f.caller.SendOnion(route, payload[:1])
}

func (f *fastIssuer) keyID() []byte {
	id := sha256.Sum256(f.encoded)
	return id[:]
}

func TestATokenHoldersRendezvousWaitsAtAFastRelay(t *testing.T) {
	issuer := newFastIssuer(t)
	o := newOnionNet(t)
	plain := o.start(onionNodeSpec{relay: true})
	fast := o.start(issuer.relaySpec(t, issuer.certified, plain))
	end := o.start(onionNodeSpec{maxPeers: 2, links: []*Node{plain, fast}, authority: issuer.pin()})
	waitForOnionKeys(t, end, plain, fast)
	for range 3 {
		address, err := end.OpenOnionRendezvous(OnionRendezvousOptions{FastIssuer: issuer.keyID()}, 10*time.Second)
		if err != nil {
			t.Fatalf("OpenOnionRendezvous: %v", err)
		}
		parsed, _ := parseRendezvousAddress(address)
		if parsed.relay != onionID(fast) {
			t.Fatal("a token holder's rendezvous waits at a plain relay while a fast one is known")
		}
		end.CloseOnionRendezvous(address)
	}
}

// firstRelays draws end's rendezvous candidates draws times and counts how
// often each relay came first.
func firstRelays(end *Node, fastIssuer []byte, draws int) map[string]int {
	first := map[string]int{}
	for range draws {
		if candidates := end.rendezvousRelays(nil, false, fastIssuer); len(candidates) > 0 {
			first[candidates[0]]++
		}
	}
	return first
}

func TestAFastAdvertForAnotherIssuerGetsNoPreference(t *testing.T) {
	pinned, rogue := newFastIssuer(t), newFastIssuer(t)
	rogue.authority = pinned.authority
	o := newOnionNet(t)
	plain := o.start(onionNodeSpec{relay: true})
	claimed := o.start(rogue.relaySpec(t, rogue.certified, plain))
	end := o.start(onionNodeSpec{maxPeers: 2, links: []*Node{plain, claimed}, authority: pinned.pin()})
	waitForOnionKeys(t, end, plain, claimed)

	first := firstRelays(end, pinned.keyID(), 64)
	if first[onionID(plain)] == 0 || first[onionID(claimed)] == 0 {
		t.Fatalf("a relay fast for an issuer the client does not pin was preferred: %v", first)
	}
	local := &onionRendezvous{address: rendezvousAddress{relay: onionID(claimed)}}
	tokens := [][]byte{pinned.token(t), pinned.token(t)}
	_, err := end.buildRendezvousRoute(local, rendezvousAddress{relay: onionID(plain)}, OnionRouteOptions{Tokens: tokens})
	if !errors.Is(err, ErrOnionNoRoute) {
		t.Fatalf("tokens were routed through a relay that does not redeem them: %v", err)
	}
}

func TestATokenlessRendezvousIgnoresFastAdverts(t *testing.T) {
	issuer := newFastIssuer(t)
	o := newOnionNet(t)
	plain := o.start(onionNodeSpec{relay: true})
	fast := o.start(issuer.relaySpec(t, issuer.certified, plain))
	end := o.start(onionNodeSpec{maxPeers: 2, links: []*Node{plain, fast}, authority: issuer.pin()})
	waitForOnionKeys(t, end, plain, fast)

	first := firstRelays(end, nil, 64)
	if first[onionID(plain)] == 0 || first[onionID(fast)] == 0 {
		t.Fatalf("a call without tokens does not draw evenly among relays: %v", first)
	}
}

// A relay whose pass table is full refuses the route before it spends the
// token, so the sender can pay the same token there once a pass frees up.
func TestAFullPassTableLeavesTheTokenUnspent(t *testing.T) {
	issuer := newFastIssuer(t)
	relay, err := newFastRelay(issuer.config())
	if err != nil {
		t.Fatal(err)
	}
	for i := range fastPassLimit {
		var held [passSize]byte
		binary.BigEndian.PutUint32(held[:], uint32(i))
		relay.passes[held] = &fastPass{bucket: nat.NewTokenBucket(relay.rate, relay.rate), used: time.Now()}
	}
	probe := onionHop{fast: true, pass: [passSize]byte{0xff}, token: issuer.token(t)}

	if refusal, ok := relay.admit(probe, onionWireSize); ok || refusal != onionReplyOverLimit {
		t.Fatalf("a full relay answered %d, %v; want over its limit", refusal, ok)
	}
	delete(relay.passes, [passSize]byte{})
	if _, ok := relay.admit(probe, onionWireSize); !ok {
		t.Fatal("the token a full relay refused was spent anyway")
	}
}

// A pass smaller than one packet would spend a route's token and then
// refuse the probe it came in.
func TestAFastRelayRefusesAPassBudgetBelowOnePacket(t *testing.T) {
	config := newFastIssuer(t).config()
	config.PassKBPS = 2
	if _, err := newFastRelay(config); err == nil {
		t.Fatal("a pass budget below one onion packet a second was accepted")
	}
	config.PassKBPS = 3
	if _, err := newFastRelay(config); err != nil {
		t.Fatalf("a pass budget of one onion packet a second was refused: %v", err)
	}
}
