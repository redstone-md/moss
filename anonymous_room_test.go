package moss_test

import (
	"crypto/ed25519"
	"net/http"
	"net/http/httptest"
	"testing"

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
