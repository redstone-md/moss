package mesh

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/overlay"
)

func newHostKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return key
}

func TestHostRecordSignatureBindsEveryField(t *testing.T) {
	key := newHostKey(t)
	public := key.Public().(ed25519.PublicKey)
	lookup := anonymousLookupKey([]byte("room key"), public)
	now := time.Now()
	provider := "provider"
	record := signHostRecord(key, lookup, provider, []string{"203.0.113.1:4000"}, now)
	if !verifyHostRecord(public, lookup, provider, record, now) {
		t.Fatal("a fresh record did not verify")
	}
	other := newHostKey(t).Public().(ed25519.PublicKey)
	tampered := record
	tampered.Attachments = []string{"203.0.113.66:4000"}
	for name, ok := range map[string]bool{
		"foreign key":        verifyHostRecord(other, lookup, provider, record, now),
		"other lookup key":   verifyHostRecord(public, overlay.ChannelKey("elsewhere"), provider, record, now),
		"other provider":     verifyHostRecord(public, lookup, "replayer", record, now),
		"swapped attachment": verifyHostRecord(public, lookup, provider, tampered, now),
		"expired":            verifyHostRecord(public, lookup, provider, record, now.Add(hostRecordLifetime+hostRecordSkew+time.Second)),
		"too far ahead":      verifyHostRecord(public, lookup, provider, signHostRecord(key, lookup, provider, record.Attachments, now.Add(hostRecordMaxFuture)), now),
		"unsigned":           verifyHostRecord(public, lookup, provider, reachabilityHint{Attachments: record.Attachments}, now),
	} {
		if ok {
			t.Errorf("%s: record verified", name)
		}
	}
}

func TestHostRecordKeepsTheLegacyHintShape(t *testing.T) {
	key := newHostKey(t)
	payload := encodeHint(signHostRecord(key, overlay.ChannelKey("k"), "p", []string{"203.0.113.1:4000"}, time.Now()))
	var legacy struct {
		Attachments []string `json:"att"`
	}
	if err := json.Unmarshal(payload, &legacy); err != nil || len(legacy.Attachments) != 1 {
		t.Fatalf("an old decoder cannot read the record: %v %s", err, payload)
	}
}

// startHiddenPeer starts a hidden node of role in the shared test room, keyed
// to hostKey: a host signs with it, a guest verifies with its public half.
func startHiddenPeer(t *testing.T, role anonymousRole, hostKey ed25519.PrivateKey, seeds ...string) *Node {
	t.Helper()
	n := newHiddenNode(t, role, seeds...)
	public := hostKey.Public().(ed25519.PublicKey)
	n.anon.hostPublic = public
	n.anon.lookupKey = anonymousLookupKey(n.roomKey, public)
	if role == anonymousHost {
		n.anon.hostKey = hostKey
	}
	if code := n.Start(); code != MOSS_OK {
		t.Fatalf("Start: %d (%s)", code, n.LastError())
	}
	t.Cleanup(func() { n.Stop() })
	return n
}

func waitForHostRecords(t *testing.T, core *Node, key overlay.NodeID, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(core.overlayStore.Get(key, time.Now())) >= want {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("core holds %d host records, want %d", len(core.overlayStore.Get(key, time.Now())), want)
}

func waitForRelayedPeer(t *testing.T, n *Node, peerID string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if peer := n.peerByID(peerID); peer != nil && peer.relayed {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("%s never became a relayed peer; info=%s", peerID[:8], n.MeshInfoJSON())
}

// A guest finds the host only by its signed record and reaches it through
// the core that record names; a record signed by any other key is never
// acted on, so its cores never see the guest.
func TestGuestReachesOnlyVerifiedHosts(t *testing.T) {
	core := startOverlayNode(t, "substrate")
	makeCore(core)
	elsewhere := startOverlayNode(t, "substrate")
	makeCore(elsewhere)
	hostKey := newHostKey(t)
	host := startHiddenPeer(t, anonymousHost, hostKey, nodeAddr(core))
	// A link holder knows the lookup key and posts its own record there,
	// naming a core of its choosing, under a key that is not the host's.
	forger := newHiddenNode(t, anonymousHost, nodeAddr(core), nodeAddr(elsewhere))
	forger.anon.hostKey = newHostKey(t)
	forger.anon.lookupKey = host.anon.lookupKey
	if code := forger.Start(); code != MOSS_OK {
		t.Fatalf("forger Start: %d", code)
	}
	t.Cleanup(func() { forger.Stop() })
	waitForHostRecords(t, core, host.anon.lookupKey, 2)

	guest := startHiddenPeer(t, anonymousGuest, hostKey, nodeAddr(core))
	waitForRelayedPeer(t, guest, host.localPeerID())
	if guest.peerByID(forger.localPeerID()) != nil || guest.anon.isHost(forger.localPeerID()) {
		t.Fatal("guest trusted a record signed by another key")
	}
	if elsewhere.peerByID(guest.localPeerID()) != nil || guest.anon.mayDial(nodeAddr(elsewhere)) {
		t.Fatal("guest reached a core only a forged record named")
	}
}

// Anyone can announce itself as a core and grind an id next to a room's
// lookup key; the operator's configured cores still come first.
func TestAnonymousSeedsPreferConfiguredCores(t *testing.T) {
	announced := newHostKey(t).Public().(ed25519.PublicKey)
	nearest, _ := overlay.IDFromHex(hex.EncodeToString(announced))
	posture := &anonymousPosture{lookupKey: nearest, seeds: func() []anonymousSeed {
		return []anonymousSeed{
			{id: hex.EncodeToString(announced), addr: "203.0.113.66:4000"},
			{addr: "203.0.113.2:4000", configured: true},
			{id: hex.EncodeToString(newHostKey(t).Public().(ed25519.PublicKey)), addr: "203.0.113.1:4000", configured: true},
		}
	}}
	want := []string{"203.0.113.1:4000", "203.0.113.2:4000", "203.0.113.66:4000"}
	if got := posture.orderedSeeds(); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("seed order %v, want %v", got, want)
	}
}

// A guest whose host is nowhere tries only the few seeds nearest the key.
func TestGuestWalkStaysNearTheKey(t *testing.T) {
	addrs := make([]string, anonymousWalkDepth+2)
	counts := make(map[string]*atomic.Int32, len(addrs))
	for i := range addrs {
		addr, accepted := decoyListener(t)
		addrs[i], counts[addr] = addr, accepted
	}
	guest := newHiddenNode(t, anonymousGuest, addrs...)
	guest.anon.hostPublic = newHostKey(t).Public().(ed25519.PublicKey)
	if code := guest.Start(); code != MOSS_OK {
		t.Fatalf("Start: %d", code)
	}
	t.Cleanup(func() { guest.Stop() })
	ordered := guest.anon.orderedSeeds()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && counts[ordered[anonymousWalkDepth-1]].Load() == 0 {
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(2 * anonymousTick) // a walk that ignored its bound would move on now
	for i, addr := range ordered {
		if tried := counts[addr].Load() > 0; tried != (i < anonymousWalkDepth) {
			t.Fatalf("seed %d tried=%v", i, tried)
		}
	}
}
