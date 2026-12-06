package main

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/mesh"
	"github.com/redstone-md/moss/internal/onion"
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

// A host meets the other end of a call at rendezvous: it gets an address to
// hand over, opens a route by the other end's address, and reads which
// relays, and whose, carry it.
func TestFFIRendezvousRouteIsOpenedByAddressAndKeptByMailbox(t *testing.T) {
	relay := startFFIOnionNode(t, `{`+ffiOnionBase+`,"onion_relay":{"enabled":true,"operator":"mosh"}}`)
	first := registry[relay]
	if first.OnionRelay().Operator != "mosh" {
		t.Fatalf("config operator parsed as %+v", first.OnionRelay())
	}
	if code := setOnionRelay(relay, 1, 64); code != mesh.MOSS_OK || first.OnionRelay().Operator != "mosh" {
		t.Fatalf("a runtime consent change dropped the operator: %+v", first.OnionRelay())
	}

	if _, code := openOnionRendezvous(relay, "not an address", 0, nil, time.Second); code != mesh.MOSS_ERR_CONFIG_INVALID {
		t.Fatalf("a malformed avoid address returned %d", code)
	}
	if _, code := openOnionRendezvous(relay, "", 0, nil, time.Second); code != mesh.MOSS_ERR_ONION_NO_ROUTE {
		t.Fatalf("a rendezvous with no other relay known returned %d", code)
	}
	key, err := onion.DeriveKey([]byte("someone else's rendezvous"))
	if err != nil {
		t.Fatal(err)
	}
	address := strings.Repeat("ab", 32) + "." + strings.Repeat("cd", 32) + "." + hex.EncodeToString(key.Public())
	if code := openOnionRendezvousRoute(relay, address, address, 0, 0, nil, time.Second); code != mesh.MOSS_ERR_ONION_NO_ROUTE {
		t.Fatalf("a route from a rendezvous this node does not hold returned %d", code)
	}
}

// A host hands a tokened route its tokens as comma-separated hex.
func TestFFITokensAreReadAsCommaSeparatedHex(t *testing.T) {
	tokens, ok := decodeTokens("0a0b,0c")
	if !ok || len(tokens) != 2 || tokens[0][1] != 0x0b || tokens[1][0] != 0x0c {
		t.Fatalf("decodeTokens read %x, %v", tokens, ok)
	}
	for _, bad := range []string{"", "0a,,0b", "zz"} {
		if _, ok := decodeTokens(bad); ok {
			t.Fatalf("decodeTokens accepted %q", bad)
		}
	}
}

// Malformed host input is refused as such, with the reason in
// Moss_LastError: a NULL address alone would not tell a host why.
func TestFFIOnionCallsRefuseMalformedInputWithAReason(t *testing.T) {
	handle := startFFIOnionNode(t, "{"+ffiOnionBase+"}")
	key, err := onion.DeriveKey([]byte("a rendezvous"))
	if err != nil {
		t.Fatal(err)
	}
	address := strings.Repeat("ab", 32) + "." + strings.Repeat("cd", 32) + "." + hex.EncodeToString(key.Public())
	badIssuer, badTokens := "not hex", "zz"
	calls := []struct {
		reason string
		call   func() int32
	}{
		{"distinct", func() int32 {
			_, code := openOnionRendezvous(handle, "", 2, nil, time.Second)
			return code
		}},
		{"fast issuer", func() int32 {
			_, code := openOnionRendezvous(handle, "", 0, &badIssuer, time.Second)
			return code
		}},
		{"distinct", func() int32 {
			return openOnionRendezvousRoute(handle, address, address, 0, -1, nil, time.Second)
		}},
		{"tokens", func() int32 {
			return openOnionRendezvousRoute(handle, address, address, 0, 0, &badTokens, time.Second)
		}},
	}
	for i, c := range calls {
		if code := c.call(); code != mesh.MOSS_ERR_CONFIG_INVALID {
			t.Fatalf("call %d with bad %s returned %d", i, c.reason, code)
		}
		if lastError := registry[handle].LastError(); !strings.Contains(lastError, c.reason) {
			t.Fatalf("call %d with bad %s left Moss_LastError %q", i, c.reason, lastError)
		}
	}
}
