// Package onion seals and peels Sphinx packets for Moss onion routing.
//
// It is a thin adapter over github.com/lightningnetwork/lightning-onion
// (MIT, maintained by Lightning Labs as the onion layer of lnd): this package
// owns no cryptography of its own. It fixes the packet geometry Moss uses,
// treats every layer payload as opaque bytes, and keeps replay state bounded.
// Who a payload is for, and what it means, is the caller's business.
package onion

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/btcsuite/btcd/btcec/v2"
	sphinx "github.com/lightningnetwork/lightning-onion"
)

// RoutingSize is the fixed size of the encrypted routing block every packet
// carries, whatever its route length and payload. PacketSize adds the
// version byte, the 33-byte ephemeral key and the 32-byte header MAC.
const (
	RoutingSize = 2048
	PacketSize  = 1 + btcec.PubKeyBytesLenCompressed + RoutingSize + sphinx.HMACSize
	// KeySize is the length of an encoded public onion key.
	KeySize = btcec.PubKeyBytesLenCompressed
)

// replyBodySize is the fixed plaintext size of a reply: lightning-onion
// refuses blobs under 256 bytes of padded message plus its length fields,
// and a fixed size keeps replies from leaking what they say.
const replyBodySize = 260

// ReplySize is the size of every reply on the wire, at every hop.
const ReplySize = sphinx.HMACSize + replyBodySize

// replayWindow bounds how many packets a key remembers for replay refusal.
const replayWindow = 1 << 16

var errReplyTooLong = errors.New("onion reply message is too long")

// Key is a node's onion key pair together with its replay memory.
type Key struct {
	private *btcec.PrivateKey
	router  *sphinx.Router
}

// DeriveKey turns secret seed material into a secp256k1 onion key. The same
// seed always yields the same key, so a node can derive it from a secret it
// already holds instead of storing another one.
func DeriveKey(seed []byte) (*Key, error) {
	digest := sha256.Sum256(append([]byte("moss/onion-key/v1\x00"), seed...))
	private, _ := btcec.PrivKeyFromBytes(digest[:])
	if private.Key.IsZero() {
		return nil, errors.New("onion key seed reduced to zero")
	}
	log := newReplayLog(replayWindow)
	router := sphinx.NewRouter(&sphinx.PrivKeyECDH{PrivKey: private}, log)
	if err := router.Start(); err != nil {
		return nil, err
	}
	return &Key{private: private, router: router}, nil
}

// Public returns the compressed public key senders build layers for.
func (k *Key) Public() []byte {
	return k.private.PubKey().SerializeCompressed()
}

// ValidPublic reports whether raw is a well-formed public onion key.
func ValidPublic(raw []byte) bool {
	_, err := btcec.ParsePubKey(raw)
	return len(raw) == KeySize && err == nil
}

// Layer is one hop of a route: the hop's public key and the bytes only that
// hop can read.
type Layer struct {
	Key     []byte
	Payload []byte
}

// Seal builds one packet through layers, outermost first. The circuit it
// returns opens replies that travel back along the same route.
func Seal(layers []Layer) ([]byte, *Circuit, error) {
	if len(layers) == 0 || len(layers) > sphinx.NumMaxHops {
		return nil, nil, fmt.Errorf("onion route of %d layers is out of range", len(layers))
	}
	var path sphinx.PaymentPath
	keys := make([]*btcec.PublicKey, len(layers))
	for i, layer := range layers {
		key, err := btcec.ParsePubKey(layer.Key)
		if err != nil {
			return nil, nil, fmt.Errorf("onion layer %d key: %w", i, err)
		}
		payload, err := sphinx.NewTLVHopPayload(layer.Payload)
		if err != nil {
			return nil, nil, err
		}
		keys[i] = key
		path[i] = sphinx.OnionHop{NodePub: *key, HopPayload: payload}
	}
	session, err := btcec.NewPrivateKey()
	if err != nil {
		return nil, nil, err
	}
	packet, err := sphinx.NewOnionPacket(&path, session, nil, sphinx.RandPacketFiller, sphinx.WithMaxPayloadSize(RoutingSize))
	if err != nil {
		return nil, nil, err
	}
	var wire bytes.Buffer
	if err := packet.Encode(&wire); err != nil {
		return nil, nil, err
	}
	circuit := sphinx.NewOnionErrorDecrypter(&sphinx.Circuit{SessionKey: session, PaymentPath: keys})
	return wire.Bytes(), &Circuit{decrypter: circuit}, nil
}

// Peeled is what one hop learns from a packet: its own payload, the packet
// to pass on (nil at the exit) and the way back to the sender.
type Peeled struct {
	Payload []byte
	Next    []byte
	Return  *Return
}

// Exit reports whether this hop is the last layer of the route.
func (p Peeled) Exit() bool {
	return p.Next == nil
}

// Peel removes this key's layer from packet. It fails on a packet sealed for
// another key, a tampered packet, and a packet this key has already peeled.
func (k *Key) Peel(packet []byte) (Peeled, error) {
	if len(packet) != PacketSize {
		return Peeled{}, fmt.Errorf("onion packet is %d bytes, want %d", len(packet), PacketSize)
	}
	var decoded sphinx.OnionPacket
	if err := decoded.Decode(bytes.NewReader(packet)); err != nil {
		return Peeled{}, err
	}
	processed, err := k.router.ProcessOnionPacket(&decoded, nil, 0, sphinx.WithTLVPayloadOnly())
	if err != nil {
		return Peeled{}, err
	}
	encrypter, err := sphinx.NewOnionErrorEncrypter(k.router, decoded.EphemeralKey)
	if err != nil {
		return Peeled{}, err
	}
	peeled := Peeled{Payload: processed.Payload.Payload, Return: &Return{encrypter: encrypter}}
	if processed.Action == sphinx.MoreHops {
		var next bytes.Buffer
		if err := processed.NextPacket.Encode(&next); err != nil {
			return Peeled{}, err
		}
		peeled.Next = next.Bytes()
	}
	return peeled, nil
}

// Return carries replies from one hop back towards the sender.
type Return struct {
	encrypter *sphinx.OnionErrorEncrypter
}

// Originate starts a reply at this hop. msg must fit the fixed reply body.
func (r *Return) Originate(msg []byte) []byte {
	if len(msg) > replyBodySize-2 {
		msg = []byte(errReplyTooLong.Error())
	}
	body := make([]byte, replyBodySize)
	binary.BigEndian.PutUint16(body, uint16(len(msg)))
	copy(body[2:], msg)
	return r.encrypter.EncryptError(true, body)
}

// Wrap adds this hop's layer to a reply coming back from further along.
func (r *Return) Wrap(reply []byte) []byte {
	return r.encrypter.EncryptError(false, reply)
}

// Circuit is the sender's memory of one sealed packet.
type Circuit struct {
	decrypter *sphinx.OnionErrorDecrypter
}

// Open decrypts a reply and names the zero-based layer that originated it.
func (c *Circuit) Open(reply []byte) (int, []byte, error) {
	decrypted, err := c.decrypter.DecryptError(reply)
	if err != nil {
		return 0, nil, err
	}
	body := decrypted.Message
	if len(body) < 2 || int(binary.BigEndian.Uint16(body))+2 > len(body) {
		return 0, nil, errors.New("onion reply body is malformed")
	}
	return decrypted.SenderIdx - 1, body[2 : 2+binary.BigEndian.Uint16(body)], nil
}

// MaxExitPayload is the largest exit payload that fits beside forwarding
// layers carrying payloads of the given sizes.
func MaxExitPayload(forwardPayloads []int) int {
	remaining := RoutingSize
	for _, size := range forwardPayloads {
		remaining -= varintSize(size) + size + sphinx.HMACSize
	}
	remaining -= sphinx.HMACSize
	if remaining-1 < 0xfd {
		return max(0, remaining-1)
	}
	return remaining - 3
}

// varintSize is the length prefix lightning-onion writes before a payload.
func varintSize(n int) int {
	if n < 0xfd {
		return 1
	}
	return 3
}
