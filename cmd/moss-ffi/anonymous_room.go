package main

/*
#include <stdint.h>
typedef int64_t MossHandle;
*/
import "C"

import (
	"crypto/ed25519"

	"github.com/redstone-md/moss/internal/mesh"
)

// Moss_HostAnonymousRoom is optional and additive: it listens in room under a
// throwaway identity that never touches the keystore. hostSeed is the 32-byte
// Ed25519 seed of the room's host key; guests verify host records with its
// public half. Subscribe, publish and leave with the *Room calls.
//
//export Moss_HostAnonymousRoom
func Moss_HostAnonymousRoom(handle C.MossHandle, room *C.char, psk *C.uint8_t, pskLength C.uint32_t, hostSeed *C.uint8_t) C.int32_t {
	if room == nil || hostSeed == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	return C.int32_t(hostAnonymousRoom(int64(handle), C.GoString(room), bytesFromPointer(psk, int(pskLength)), bytesFromPointer(hostSeed, ed25519.SeedSize)))
}

// Moss_JoinAnonymousRoom is optional and additive: it joins room as a guest
// under a throwaway identity and talks only to hosts whose records verify
// under the 32-byte hostPublicKey.
//
//export Moss_JoinAnonymousRoom
func Moss_JoinAnonymousRoom(handle C.MossHandle, room *C.char, psk *C.uint8_t, pskLength C.uint32_t, hostPublicKey *C.uint8_t) C.int32_t {
	if room == nil || hostPublicKey == nil {
		return C.int32_t(mesh.MOSS_ERR_CONFIG_INVALID)
	}
	return C.int32_t(joinAnonymousRoom(int64(handle), C.GoString(room), bytesFromPointer(psk, int(pskLength)), bytesFromPointer(hostPublicKey, ed25519.PublicKeySize)))
}

func hostAnonymousRoom(handle int64, room string, psk, seed []byte) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	if len(seed) != ed25519.SeedSize {
		return mesh.MOSS_ERR_CONFIG_INVALID
	}
	return node.HostAnonymousRoom(room, psk, ed25519.NewKeyFromSeed(seed))
}

func joinAnonymousRoom(handle int64, room string, psk, hostPublic []byte) int32 {
	node, code := getNode(handle)
	if code != mesh.MOSS_OK {
		return code
	}
	return node.JoinAnonymousRoom(room, psk, hostPublic)
}
