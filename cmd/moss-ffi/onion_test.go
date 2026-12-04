package main

import (
	"strings"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/mesh"
)

func startFFIOnionNode(t *testing.T, config string) int64 {
	t.Helper()
	previous := registry
	t.Cleanup(func() { registry = previous })
	registry = make(map[int64]*mesh.Node)
	handle := initNode("ffi-onion", nil, config)
	if handle <= 0 {
		t.Fatalf("initNode: %d", handle)
	}
	node := registry[handle]
	if code := node.Start(); code != mesh.MOSS_OK {
		t.Fatalf("Start: %d", code)
	}
	t.Cleanup(func() { node.Stop() })
	return handle
}

const ffiOnionBase = `"network_id":"moss-ffi-test-onion","trackers":[],"dht_enabled":false,"lan_discovery_enabled":false,"masq":{"enabled":false}`

// Relaying is opt-in: a host config without onion_relay relays nothing, and
// the owner's consent can be given and withdrawn at runtime.
func TestFFIOnionRelayIsOffUntilTheOwnerOptsIn(t *testing.T) {
	handle := startFFIOnionNode(t, "{"+ffiOnionBase+"}")
	node := registry[handle]
	if node.OnionRelay().Enabled {
		t.Fatal("a node relays onion traffic without its owner's consent")
	}
	if code := setOnionRelay(handle, 1, 64); code != mesh.MOSS_OK || !node.OnionRelay().Enabled {
		t.Fatalf("opting in returned %d, relay %+v", code, node.OnionRelay())
	}
	if code := setOnionRelay(handle, 0, 0); code != mesh.MOSS_OK || node.OnionRelay().Enabled {
		t.Fatalf("opting out returned %d, relay %+v", code, node.OnionRelay())
	}
	if code := setOnionRelay(handle, 2, 0); code != mesh.MOSS_ERR_CONFIG_INVALID {
		t.Fatalf("an invalid consent value returned %d", code)
	}

	opted := startFFIOnionNode(t, `{`+ffiOnionBase+`,"onion_relay":{"enabled":true,"max_bandwidth_kbps":64}}`)
	if relay := registry[opted].OnionRelay(); !relay.Enabled || relay.MaxBandwidthKBPS != 64 {
		t.Fatalf("config opt-in parsed as %+v", relay)
	}
}

// Onion failures reach hosts as distinct codes with the reason readable
// through Moss_LastError.
func TestFFIOnionFailuresHaveTheirOwnCodes(t *testing.T) {
	handle := startFFIOnionNode(t, "{"+ffiOnionBase+"}")
	peer := strings.Repeat("ab", 32)

	if code := openOnionRoute(handle, peer, 0, "", time.Second); code != mesh.MOSS_ERR_ONION_NO_ROUTE {
		t.Fatalf("a route nobody can build returned %d", code)
	}
	if !strings.Contains(registry[handle].LastError(), "onion route unavailable") {
		t.Fatalf("LastError after a failed route: %q", registry[handle].LastError())
	}
	if code := sendOnion(handle, peer, []byte("x")); code != mesh.MOSS_ERR_ONION_NOT_OPEN {
		t.Fatalf("a send without a route returned %d", code)
	}
	if code := sendOnion(-99, peer, []byte("x")); code != mesh.MOSS_ERR_INVALID_HANDLE {
		t.Fatalf("an unknown handle returned %d", code)
	}
	hop := &mesh.OnionHopError{Hop: 2, Relays: 2, Reason: mesh.OnionHopUnreachable}
	if code := onionErrorCode(hop); code != mesh.MOSS_ERR_ONION_HOP_FAILED {
		t.Fatalf("a hop failure maps to %d", code)
	}
}
