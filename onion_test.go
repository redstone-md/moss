package moss_test

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	moss "github.com/redstone-md/moss"
)

// A Go host opens a two-relay onion route through relays that opted in by
// config, and its payload reaches the target's packet callback.
func TestGoOnionRouteDeliversOverTwoRelays(t *testing.T) {
	tracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("d8:intervali1e5:peers0:e")) }))
	defer tracker.Close()
	off := false
	start := func(maxPeers int, relay *moss.OnionRelayConfig, links ...*moss.Node) *moss.Node {
		t.Helper()
		cfg := moss.Config{
			NetworkID: "onion-go-" + t.Name(), Trackers: []string{tracker.URL}, DHTEnabled: &off,
			LANDiscoveryEnabled: &off, Masq: &moss.MasqConfig{}, MaxPeers: maxPeers, OnionRelay: relay,
		}
		for _, link := range links {
			cfg.StaticPeers = append(cfg.StaticPeers, fmt.Sprintf("127.0.0.1:%d", link.ListenPort()))
		}
		node, err := moss.NewNode("onion-go", nil, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = node.Stop() })
		return node
	}
	consent := &moss.OnionRelayConfig{Enabled: true}
	first := start(0, consent)
	second := start(0, consent, first)
	target := start(0, nil, second)
	sender := start(1, nil, first)
	received := make(chan string, 1)
	target.SetPacketCallback(func(_ [32]byte, data []byte) { received <- string(data) })

	pub := target.PublicKey()
	targetID := hex.EncodeToString(pub[:])
	var err error
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if err = sender.OpenOnionRoute(targetID, moss.OnionRouteOptions{}, 5*time.Second); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("OpenOnionRoute: %v", err)
	}
	if err := sender.SendOnion(targetID, []byte("hello through the onion")); err != nil {
		t.Fatalf("SendOnion: %v", err)
	}
	select {
	case got := <-received:
		if got != "hello through the onion" {
			t.Fatalf("target received %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the payload never reached the target")
	}
}

// A Go host pins the fast relay authority in its config; a key that is no
// Ed25519 public key is refused instead of trusting no fast relay silently.
func TestGoConfigPinsTheFastRelayAuthority(t *testing.T) {
	off := false
	config := func(authority string) moss.Config {
		return moss.Config{NetworkID: "onion-go-" + t.Name(), DHTEnabled: &off, LANDiscoveryEnabled: &off, OnionFastAuthority: authority}
	}
	if _, err := moss.NewNode("onion-go", nil, config("not a key")); err == nil {
		t.Fatal("a malformed fast relay authority was accepted")
	}
	node, err := moss.NewNode("onion-go", nil, config(base64.StdEncoding.EncodeToString(make([]byte, ed25519.PublicKeySize))))
	if err != nil {
		t.Fatalf("a well-formed fast relay authority was refused: %v", err)
	}
	_ = node.Stop()
}
