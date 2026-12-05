package main

/*
#include <stdint.h>
typedef int64_t MossHandle;
*/
import "C"

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/redstone-md/moss/internal/mesh"
)

// Moss_SetOnionRelay applies the owner's consent to relay others' onion
// traffic (enabled 0 or 1) and its budget in KiB/s (0 keeps the default).
//
//export Moss_SetOnionRelay
func Moss_SetOnionRelay(handle C.MossHandle, enabled C.int32_t, maxBandwidthKBPS C.int32_t) C.int32_t {
	return C.int32_t(setOnionRelay(int64(handle), int32(enabled), int(maxBandwidthKBPS)))
}

// Moss_OpenOnionRoute builds and confirms an onion route to peerID. hops is
// the relay count (0 for the default of 2, at most 3); relays, when not NULL
// or empty, names them instead as comma-separated hex ids in route order. It
// blocks for up to timeoutMS.
//
//export Moss_OpenOnionRoute
func Moss_OpenOnionRoute(handle C.MossHandle, peerID *C.char, hops C.int32_t, relays *C.char, timeoutMS C.int32_t) C.int32_t {
	if peerID == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	return C.int32_t(openOnionRoute(int64(handle), C.GoString(peerID), int(hops), cString(relays), time.Duration(timeoutMS)*time.Millisecond))
}

// Moss_SendOnion sends data over the open onion route to peerID without
// waiting for delivery.
//
//export Moss_SendOnion
func Moss_SendOnion(handle C.MossHandle, peerID *C.char, data *C.uint8_t, length C.int32_t) C.int32_t {
	if peerID == nil || length < 0 {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	return C.int32_t(sendOnion(int64(handle), C.GoString(peerID), bytesFromPointer(data, int(length))))
}

// Moss_CloseOnionRoute forgets the onion route to peerID.
//
//export Moss_CloseOnionRoute
func Moss_CloseOnionRoute(handle C.MossHandle, peerID *C.char) C.int32_t {
	node, code := getNode(int64(handle))
	if code != mesh.MOSS_OK {
		return C.int32_t(code)
	}
	if peerID == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	node.CloseOnionRoute(C.GoString(peerID))
	return C.int32_t(mesh.MOSS_OK)
}

// Moss_OnionRoute returns the relays of the open route to peerID as
// comma-separated hex ids in route order, "" when none is open, or NULL for
// an unknown handle. Free the string with Moss_Free.
//
//export Moss_OnionRoute
func Moss_OnionRoute(handle C.MossHandle, peerID *C.char) *C.char {
	node, code := getNode(int64(handle))
	if code != mesh.MOSS_OK || peerID == nil {
		return nil
	}
	relays, _ := node.OnionRoute(C.GoString(peerID))
	return C.CString(strings.Join(relays, ","))
}

// Moss_OpenOnionRendezvous registers a fresh rendezvous mailbox at a
// consenting relay and returns its address ("<mailbox>.<relay>.<key>" in
// hex) for the other end, or NULL with Moss_LastError set. avoid, when not
// NULL or empty, is the other end's address: its relay is never chosen, nor
// any relay of its operator when distinctOperators is 1. It blocks for up to
// timeoutMS. Free the string with Moss_Free.
//
//export Moss_OpenOnionRendezvous
func Moss_OpenOnionRendezvous(handle C.MossHandle, avoid *C.char, distinctOperators C.int32_t, timeoutMS C.int32_t) *C.char {
	opts := mesh.OnionRendezvousOptions{Avoid: cString(avoid), DistinctOperators: distinctOperators == 1}
	address, code := openOnionRendezvous(int64(handle), opts, time.Duration(timeoutMS)*time.Millisecond)
	if code != mesh.MOSS_OK {
		return nil
	}
	return C.CString(address)
}

// Moss_OpenOnionFastRendezvous is Moss_OpenOnionRendezvous for a caller
// holding tokens of the issuer fastIssuer (hex of its 32-byte key id): it
// waits at a relay that advertises it redeems them when one is known, so a
// route paid with them can end there.
//
//export Moss_OpenOnionFastRendezvous
func Moss_OpenOnionFastRendezvous(handle C.MossHandle, avoid *C.char, distinctOperators C.int32_t, fastIssuer *C.char, timeoutMS C.int32_t) *C.char {
	issuer, err := hex.DecodeString(cString(fastIssuer))
	if err != nil || len(issuer) == 0 {
		return nil
	}
	opts := mesh.OnionRendezvousOptions{Avoid: cString(avoid), DistinctOperators: distinctOperators == 1, FastIssuer: issuer}
	address, code := openOnionRendezvous(int64(handle), opts, time.Duration(timeoutMS)*time.Millisecond)
	if code != mesh.MOSS_OK {
		return nil
	}
	return C.CString(address)
}

// Moss_CloseOnionRendezvous forgets the rendezvous at address.
//
//export Moss_CloseOnionRendezvous
func Moss_CloseOnionRendezvous(handle C.MossHandle, address *C.char) C.int32_t {
	node, code := getNode(int64(handle))
	if code != mesh.MOSS_OK {
		return C.int32_t(code)
	}
	if address == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	node.CloseOnionRendezvous(C.GoString(address))
	return C.int32_t(mesh.MOSS_OK)
}

// Moss_OpenOnionRendezvousRoute builds and confirms a route from this node's
// rendezvous at local to the other end's at remote, over hops relays (0 for
// 2, at most 3), all of distinct operators when distinctOperators is 1. The
// route is then known by remote's mailbox id, the first field of its
// address: Moss_SendOnion, Moss_OnionRoute and Moss_CloseOnionRoute take
// that id, and the other end's packets arrive under it. It blocks for up to
// timeoutMS.
//
//export Moss_OpenOnionRendezvousRoute
func Moss_OpenOnionRendezvousRoute(handle C.MossHandle, local, remote *C.char, hops, distinctOperators, timeoutMS C.int32_t) C.int32_t {
	if local == nil || remote == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	opts := mesh.OnionRouteOptions{Hops: int(hops), DistinctOperators: distinctOperators == 1}
	return C.int32_t(openOnionRendezvousRoute(int64(handle), C.GoString(local), C.GoString(remote), opts, time.Duration(timeoutMS)*time.Millisecond))
}

// Moss_OpenOnionRendezvousRouteWithTokens is Moss_OpenOnionRendezvousRoute
// through fast relays only, paying each relay in route order with one
// Privacy Pass token: tokens is the comma-separated hex of exactly hops
// tokens (2 when hops is 0). Each relay spends its token when the route
// opens and then carries it on a pass budget of its own, inside the relay
// owner's limit for all onion traffic; a relay that refuses
// its token fails the open with MOSS_ERR_ONION_HOP_FAILED and a
// Moss_LastError naming that relay. Tokens are spent even when a later hop
// fails, so a retry takes fresh ones.
//
//export Moss_OpenOnionRendezvousRouteWithTokens
func Moss_OpenOnionRendezvousRouteWithTokens(handle C.MossHandle, local, remote *C.char, hops, distinctOperators C.int32_t, tokens *C.char, timeoutMS C.int32_t) C.int32_t {
	if local == nil || remote == nil || tokens == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	paid, ok := decodeTokens(C.GoString(tokens))
	if !ok {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	opts := mesh.OnionRouteOptions{Hops: int(hops), DistinctOperators: distinctOperators == 1, Tokens: paid}
	return C.int32_t(openOnionRendezvousRoute(int64(handle), C.GoString(local), C.GoString(remote), opts, time.Duration(timeoutMS)*time.Millisecond))
}

// decodeTokens reads comma-separated hex tokens.
func decodeTokens(text string) ([][]byte, bool) {
	var tokens [][]byte
	for _, part := range strings.Split(text, ",") {
		token, err := hex.DecodeString(part)
		if err != nil || len(token) == 0 {
			return nil, false
		}
		tokens = append(tokens, token)
	}
	return tokens, true
}

// Moss_OnionRouteRelays returns the relays of the open route to peerID as a
// JSON array of {"id","operator"} in route order, "[]" when none is open, or
// NULL for an unknown handle. Free the string with Moss_Free.
//
//export Moss_OnionRouteRelays
func Moss_OnionRouteRelays(handle C.MossHandle, peerID *C.char) *C.char {
	node, code := getNode(int64(handle))
	if code != mesh.MOSS_OK || peerID == nil {
		return nil
	}
	relays, _ := node.OnionRouteRelays(C.GoString(peerID))
	if relays == nil {
		relays = []mesh.OnionRelayInfo{}
	}
	encoded, err := json.Marshal(relays)
	if err != nil {
		return nil
	}
	return C.CString(string(encoded))
}

// setOnionRelay keeps the operator the node was configured with: hosts
// change consent and budget, the operator belongs to whoever runs the relay.
func setOnionRelay(handle int64, enabled int32, maxBandwidthKBPS int) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	if (enabled != 0 && enabled != 1) || maxBandwidthKBPS < 0 {
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	relay := node.OnionRelay()
	relay.Enabled, relay.MaxBandwidthKBPS = enabled == 1, maxBandwidthKBPS
	node.SetOnionRelay(relay)
	return mesh.MOSS_OK
}

func openOnionRendezvous(handle int64, opts mesh.OnionRendezvousOptions, timeout time.Duration) (string, int32) {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return "", code
	}
	address, err := node.OpenOnionRendezvous(opts, timeout)
	return address, onionErrorCode(err)
}

func openOnionRendezvousRoute(handle int64, local, remote string, opts mesh.OnionRouteOptions, timeout time.Duration) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	return onionErrorCode(node.OpenOnionRendezvousRoute(local, remote, opts, timeout))
}

func openOnionRoute(handle int64, peerID string, hops int, relays string, timeout time.Duration) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	opts := mesh.OnionRouteOptions{Hops: hops}
	if relays != "" {
		opts.Relays = strings.Split(relays, ",")
	}
	return onionErrorCode(node.OpenOnionRoute(peerID, opts, timeout))
}

func sendOnion(handle int64, peerID string, data []byte) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	return onionErrorCode(node.SendOnion(peerID, data))
}

// onionErrorCode maps onion failures to the codes hosts switch on; the text
// stays readable through Moss_LastError.
func onionErrorCode(err error) int32 {
	var hopErr *mesh.OnionHopError
	switch {
	case err == nil:
		return mesh.MOSS_OK
	case errors.As(err, &hopErr):
		return mesh.MOSS_ERR_ONION_HOP_FAILED
	case errors.Is(err, mesh.ErrOnionNoRoute):
		return mesh.MOSS_ERR_ONION_NO_ROUTE
	case errors.Is(err, mesh.ErrOnionTimeout):
		return mesh.MOSS_ERR_ONION_TIMEOUT
	case errors.Is(err, mesh.ErrOnionNotOpen):
		return mesh.MOSS_ERR_ONION_NOT_OPEN
	case errors.Is(err, mesh.ErrOnionPayloadTooLarge):
		return mesh.MOSS_ERR_MESSAGE_TOO_LARGE
	case errors.Is(err, mesh.ErrOnionAddressInvalid):
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	return mesh.MOSS_ERR_INTERNAL
}
