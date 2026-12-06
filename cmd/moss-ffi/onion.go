package main

/*
#include <stdint.h>
typedef int64_t MossHandle;
*/
import "C"

import (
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

func setOnionRelay(handle int64, enabled int32, maxBandwidthKBPS int) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	if (enabled != 0 && enabled != 1) || maxBandwidthKBPS < 0 {
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	node.SetOnionRelay(mesh.OnionRelayConfig{Enabled: enabled == 1, MaxBandwidthKBPS: maxBandwidthKBPS})
	return mesh.MOSS_OK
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
	}
	return mesh.MOSS_ERR_INTERNAL
}
