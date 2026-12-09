package main

/*
#include <stdint.h>
typedef int64_t MossHandle;
*/
import "C"

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
// or empty, names them as comma-separated hex ids in route order, and a
// nonzero hops must then match their count. It blocks for up to timeoutMS.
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
	return C.int32_t(closeOnion(int64(handle), peerID, (*mesh.Node).CloseOnionRoute))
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
	address, _ := openOnionRendezvous(int64(handle), cString(avoid), int32(distinctOperators), nil, time.Duration(timeoutMS)*time.Millisecond)
	return heapStringOrNull(address)
}

// Moss_OpenOnionFastRendezvous is Moss_OpenOnionRendezvous for a caller
// holding tokens of the issuer fastIssuer (hex of its 32-byte key id): it
// tries relays that advertise they redeem them first, so a route paid with
// them can end there; when those fail it may wait at another.
//
//export Moss_OpenOnionFastRendezvous
func Moss_OpenOnionFastRendezvous(handle C.MossHandle, avoid *C.char, distinctOperators C.int32_t, fastIssuer *C.char, timeoutMS C.int32_t) *C.char {
	issuer := cString(fastIssuer)
	address, _ := openOnionRendezvous(int64(handle), cString(avoid), int32(distinctOperators), &issuer, time.Duration(timeoutMS)*time.Millisecond)
	return heapStringOrNull(address)
}

// heapStringOrNull hands a host address as a string it frees with
// Moss_Free, or NULL for none.
func heapStringOrNull(address string) *C.char {
	if address == "" {
		return nil
	}
	return C.CString(address)
}

// Moss_CloseOnionRendezvous forgets the rendezvous at address.
//
//export Moss_CloseOnionRendezvous
func Moss_CloseOnionRendezvous(handle C.MossHandle, address *C.char) C.int32_t {
	return C.int32_t(closeOnion(int64(handle), address, (*mesh.Node).CloseOnionRendezvous))
}

// Moss_RetireOnionRendezvous closes the rendezvous this node opened at
// address and retires its relay: for a retirement window it is no longer
// the guard and goes last among the relays this node's rendezvous wait at,
// so a call that went silent reopens elsewhere when another relay is known.
// It refuses a NULL or malformed address with MOSS_ERR_CONFIG_INVALID, and
// one this node does not hold with MOSS_ERR_ONION_NO_ROUTE, retiring
// nothing.
//
//export Moss_RetireOnionRendezvous
func Moss_RetireOnionRendezvous(handle C.MossHandle, address *C.char) C.int32_t {
	var text *string
	if address != nil {
		held := C.GoString(address)
		text = &held
	}
	return C.int32_t(retireOnionRendezvous(int64(handle), text))
}

// retireOnionRendezvous is the body of Moss_RetireOnionRendezvous: address
// is nil for NULL. Like closeOnion it checks the handle first.
func retireOnionRendezvous(handle int64, address *string) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	if address == nil {
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	return onionErrorCode(node.RetireOnionRendezvous(*address))
}

// closeOnion is the body of both close exports: it hands name to close.
func closeOnion(handle int64, name *C.char, close func(*mesh.Node, string)) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	if name == nil {
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	close(node, C.GoString(name))
	return mesh.MOSS_OK
}

// Moss_OpenOnionRendezvousRoute builds and confirms a route from this node's
// rendezvous at local to the other end's at remote, over hops relays (0 for
// 2, at most 3), all of distinct operators when distinctOperators is 1. The
// route is then known by remote's mailbox id, the first field of its
// address: Moss_SendOnion, Moss_OnionRouteRelays and Moss_CloseOnionRoute take
// that id, and the other end's packets arrive under it. It blocks for up to
// timeoutMS.
//
//export Moss_OpenOnionRendezvousRoute
func Moss_OpenOnionRendezvousRoute(handle C.MossHandle, local, remote *C.char, hops, distinctOperators, timeoutMS C.int32_t) C.int32_t {
	if local == nil || remote == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	return C.int32_t(openOnionRendezvousRoute(int64(handle), C.GoString(local), C.GoString(remote), int32(hops), int32(distinctOperators), nil, time.Duration(timeoutMS)*time.Millisecond))
}

// Moss_OpenOnionRendezvousRouteWithTokens is Moss_OpenOnionRendezvousRoute
// through fast relays only, paying each relay in route order with one
// Privacy Pass token: tokens is the comma-separated hex of exactly hops
// tokens (2 when hops is 0). Each relay spends its token when the route
// opens and then carries it on a pass budget of its own, inside the relay
// owner's limit for all onion traffic; a relay that refuses its token fails
// the open with MOSS_ERR_ONION_HOP_FAILED and a Moss_LastError naming that
// relay. Tokens are spent even when a later hop fails, so a retry takes
// fresh ones.
//
//export Moss_OpenOnionRendezvousRouteWithTokens
func Moss_OpenOnionRendezvousRouteWithTokens(handle C.MossHandle, local, remote *C.char, hops, distinctOperators C.int32_t, tokens *C.char, timeoutMS C.int32_t) C.int32_t {
	if local == nil || remote == nil || tokens == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	paid := C.GoString(tokens)
	return C.int32_t(openOnionRendezvousRoute(int64(handle), C.GoString(local), C.GoString(remote), int32(hops), int32(distinctOperators), &paid, time.Duration(timeoutMS)*time.Millisecond))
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
	consent, err := onionFlag("enabled", enabled)
	if err == nil && maxBandwidthKBPS < 0 {
		err = fmt.Errorf("%w: bandwidth is %d KiB/s", mesh.ErrOnionOptionInvalid, maxBandwidthKBPS)
	}
	if err != nil {
		return onionErrorCode(node.NoteError(err))
	}
	relay := node.OnionRelay()
	relay.Enabled, relay.MaxBandwidthKBPS = consent, maxBandwidthKBPS
	if node.SetOnionRelay(relay) != nil {
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	return mesh.MOSS_OK
}

// openOnionRendezvous is the body of both rendezvous exports: fastIssuer is
// nil for Moss_OpenOnionRendezvous and the host's hex otherwise. Malformed
// input fails with MOSS_ERR_CONFIG_INVALID and its reason in LastError.
func openOnionRendezvous(handle int64, avoid string, distinctOperators int32, fastIssuer *string, timeout time.Duration) (string, int32) {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return "", code
	}
	distinct, err := onionFlag("distinct operators", distinctOperators)
	opts := mesh.OnionRendezvousOptions{Avoid: avoid, DistinctOperators: distinct}
	if err == nil && fastIssuer != nil {
		opts.FastIssuer, err = decodeFastIssuer(*fastIssuer)
	}
	if err != nil {
		return "", onionErrorCode(node.NoteError(err))
	}
	address, err := node.OpenOnionRendezvous(opts, timeout)
	return address, onionErrorCode(err)
}

// openOnionRendezvousRoute is the body of both rendezvous route exports:
// tokens is nil for an unpaid route and the host's comma-separated hex
// otherwise.
func openOnionRendezvousRoute(handle int64, local, remote string, hops, distinctOperators int32, tokens *string, timeout time.Duration) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	distinct, err := onionFlag("distinct operators", distinctOperators)
	opts := mesh.OnionRouteOptions{Hops: int(hops), DistinctOperators: distinct}
	if err == nil && tokens != nil {
		var ok bool
		if opts.Tokens, ok = decodeTokens(*tokens); !ok {
			err = fmt.Errorf("%w: tokens are not comma-separated hex", mesh.ErrOnionOptionInvalid)
		}
	}
	if err != nil {
		return onionErrorCode(node.NoteError(err))
	}
	return onionErrorCode(node.OpenOnionRendezvousRoute(local, remote, opts, timeout))
}

// onionFlag reads a host's 0 or 1.
func onionFlag(name string, value int32) (bool, error) {
	if value != 0 && value != 1 {
		return false, fmt.Errorf("%w: %s is %d, not 0 or 1", mesh.ErrOnionOptionInvalid, name, value)
	}
	return value == 1, nil
}

// decodeFastIssuer reads the hex of an issuer's 32-byte key id.
func decodeFastIssuer(text string) ([]byte, error) {
	issuer, err := hex.DecodeString(text)
	if err != nil || len(issuer) != sha256.Size {
		return nil, fmt.Errorf("%w: fast issuer is not the hex of a 32-byte key id", mesh.ErrOnionOptionInvalid)
	}
	return issuer, nil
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
	case errors.Is(err, mesh.ErrOnionAddressInvalid), errors.Is(err, mesh.ErrOnionOptionInvalid):
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	return mesh.MOSS_ERR_INTERNAL
}
