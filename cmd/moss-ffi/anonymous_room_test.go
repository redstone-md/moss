package main

import (
	"crypto/ed25519"
	"testing"

	"github.com/redstone-md/moss/internal/mesh"
)

// T8: an anonymous room never reads or writes the keystore, and its identity
// is not the node's.
func TestAnonymousRoomsBypassTheKeystore(t *testing.T) {
	previousLoad, previousSave := loadIdentityBytes, saveIdentityBytes
	previousRegistry := registry
	t.Cleanup(func() {
		loadIdentityBytes, saveIdentityBytes = previousLoad, previousSave
		registry = previousRegistry
	})
	registry = make(map[int64]*mesh.Node)
	keystoreCalls := 0
	loadIdentityBytes = func() ([]byte, error) { keystoreCalls++; return nil, nil }
	saveIdentityBytes = func([]byte) error { keystoreCalls++; return nil }

	handle := initNode("ffi-anonymous", nil, `{"network_id":"moss-ffi-test-anonymous","trackers":[],"dht_enabled":false,"lan_discovery_enabled":false,"masq":{"enabled":false},"anonymous_room_cores":["203.0.113.1:4000"]}`)
	if handle <= 0 {
		t.Fatalf("initNode: %d", handle)
	}
	node := registry[handle]
	if code := node.Start(); code != mesh.MOSS_OK {
		t.Fatalf("Start: %d", code)
	}
	t.Cleanup(func() { node.Stop() })
	keystoreCalls = 0

	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 7
	public := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	if code := hostAnonymousRoom(handle, "address-a", nil, seed); code != mesh.MOSS_OK {
		t.Fatalf("host: %d", code)
	}
	if code := joinAnonymousRoom(handle, "address-b", nil, public); code != mesh.MOSS_OK {
		t.Fatalf("join: %d", code)
	}
	if code := hostAnonymousRoom(handle, "address-c", nil, seed[:31]); code != mesh.MOSS_ERR_CONFIG_INVALID {
		t.Fatalf("short seed: %d", code)
	}
	if code := joinAnonymousRoom(-1, "address-d", nil, public); code != mesh.MOSS_ERR_INVALID_HANDLE {
		t.Fatalf("bad handle: %d", code)
	}
	if keystoreCalls != 0 {
		t.Fatalf("anonymous rooms touched the keystore %d times", keystoreCalls)
	}
}
