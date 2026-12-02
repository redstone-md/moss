package moss_test

import (
	"crypto/ed25519"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	moss "github.com/redstone-md/moss"
)

// A Go host reaches anonymous rooms only through the cores it pins.
func TestGoAnonymousRoomsNeedPinnedCores(t *testing.T) {
	tracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("d8:intervali1e5:peers0:e")) }))
	defer tracker.Close()
	off := false
	_, hostKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, cores := range [][]string{nil, {"203.0.113.1:4000"}} {
		n, err := moss.NewNode("anonymous-go-host", nil, moss.Config{Trackers: []string{tracker.URL}, DHTEnabled: &off, LANDiscoveryEnabled: &off, AnonymousRoomCores: cores})
		if err != nil {
			t.Fatal(err)
		}
		if err = n.Start(); err != nil {
			t.Fatal(err)
		}
		err = n.HostAnonymousRoom("requests", nil, hostKey)
		n.Stop()
		if (err == nil) != (len(cores) > 0) {
			t.Fatalf("cores %v: HostAnonymousRoom returned %v", cores, err)
		}
	}
}

// A loopback node configured to assume public reachability serves as the
// pinned core: a request and its reply cross an anonymous room through it.
func TestGoAnonymousRoomThroughLoopbackCore(t *testing.T) {
	tracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("d8:intervali1e5:peers0:e")) }))
	defer tracker.Close()
	start := func(raw string) *moss.Node {
		t.Helper()
		cfg, err := moss.ConfigFromJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Trackers = []string{tracker.URL}
		n, err := moss.NewNode("anonymous-go-app", nil, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err = n.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop() })
		return n
	}
	const isolated = `"network_id":"moss-go-test-loopback-core","dht_enabled":false,"lan_discovery_enabled":false`
	core := start(`{` + isolated + `,"assume_public_reachable":true}`)
	pinned := fmt.Sprintf(`{%s,"anonymous_room_cores":["127.0.0.1:%d"]}`, isolated, core.ListenPort())
	owner, opener := start(pinned), start(pinned)
	gotOwner, gotOpener := make(chan string, 64), make(chan string, 64)
	for n, got := range map[*moss.Node]chan string{owner: gotOwner, opener: gotOpener} {
		n.SetMessageCallback(func(channel string, _ [32]byte, data []byte) {
			select {
			case got <- channel + ":" + string(data):
			default:
			}
		})
	}
	public, hostKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	const room = "requests"
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	must("host", owner.HostAnonymousRoom(room, nil, hostKey))
	must("host subscribe", owner.SubscribeRoom(room, "req"))
	must("join", opener.JoinAnonymousRoom(room, nil, public))
	must("guest subscribe", opener.SubscribeRoom(room, "reply-51c0"))
	roundTrip := func(from *moss.Node, channel string, got <-chan string) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			_ = from.PublishRoom(room, channel, []byte("hi"))
			select {
			case msg := <-got:
				if msg == channel+":hi" {
					return
				}
			case <-time.After(250 * time.Millisecond):
			}
		}
		t.Fatalf("%s never arrived", channel)
	}
	roundTrip(opener, "req", gotOwner)
	roundTrip(owner, "reply-51c0", gotOpener)
}
