package mesh

import (
	"github.com/redstone-md/moss/internal/onion"
	"github.com/redstone-md/moss/internal/privacypass"
)

// onionMailboxHop opens a relay layer that names a mailbox instead of a node.
const onionMailboxHop byte = 1

// A fast relay's layer names the next hop and the route's pass there:
// onionFastHop || kind || next id || pass, and in the route's probe the
// token the pass is bought with after it. kind is fastHopNode or
// fastHopMailbox. Every relay gets a pass of its own, drawn at random, so
// passes on two links of a route have nothing in common.
const (
	onionFastHop   byte = 2
	fastHopNode    byte = 0
	fastHopMailbox byte = 1
	passSize            = 16
	fastHopSize         = 2 + 32 + passSize
)

// onionHop is what one relay's layer asks of it.
type onionHop struct {
	next    [32]byte
	mailbox bool
	fast    bool
	pass    [passSize]byte
	token   []byte
}

// parseOnionHop reads a relay layer: a next node id (32 bytes), a mailbox
// (onionMailboxHop || id), or a fast hop.
func parseOnionHop(payload []byte) (onionHop, bool) {
	var hop onionHop
	switch {
	case len(payload) == 32:
		copy(hop.next[:], payload)
	case len(payload) == 33 && payload[0] == onionMailboxHop:
		copy(hop.next[:], payload[1:])
		hop.mailbox = true
	case len(payload) >= fastHopSize && payload[0] == onionFastHop && payload[1] <= fastHopMailbox:
		hop.fast, hop.mailbox = true, payload[1] == fastHopMailbox
		copy(hop.next[:], payload[2:34])
		copy(hop.pass[:], payload[34:fastHopSize])
		if len(payload) > fastHopSize {
			hop.token = payload[fastHopSize:]
		}
	default:
		return hop, false
	}
	return hop, true
}

// hop is the layer relay i reads: the next hop, and on a fast route the
// relay's pass, plus its token in the probe.
func (r *onionRoute) hop(i int, probe bool) []byte {
	last := i+1 == len(r.relays)
	next := r.target
	if !last {
		next = r.relays[i+1]
	}
	nextID := decodePeerID(next)
	if r.fast == nil {
		if r.mailbox && last {
			return append([]byte{onionMailboxHop}, nextID[:]...)
		}
		return nextID[:]
	}
	kind := fastHopNode
	if r.mailbox && last {
		kind = fastHopMailbox
	}
	hop := make([]byte, 0, fastHopSize+privacypass.TokenSize)
	hop = append(append(append(hop, onionFastHop, kind), nextID[:]...), r.fast.passes[i][:]...)
	if probe {
		hop = append(hop, r.fast.tokens[i]...)
	}
	return hop
}

// maxPayload is the largest SendOnion payload this route carries.
func (r *onionRoute) maxPayload() int {
	if r.fast != nil {
		return MaxOnionFastPayload(len(r.relays))
	}
	if r.mailbox {
		return MaxOnionRendezvousPayload(len(r.relays))
	}
	return MaxOnionPayload(len(r.relays))
}

// MaxOnionPayload is the largest payload SendOnion carries over relays relays.
func MaxOnionPayload(relays int) int {
	forward := make([]int, relays)
	for i := range forward {
		forward[i] = 32
	}
	return onion.MaxExitPayload(forward) - onionExitHeader
}

// MaxOnionRendezvousPayload is the largest payload SendOnion carries to a
// rendezvous over relays relays: the last relay's layer names a mailbox.
func MaxOnionRendezvousPayload(relays int) int {
	forward := make([]int, relays)
	for i := range forward {
		forward[i] = 32
	}
	forward[relays-1]++
	return onion.MaxExitPayload(forward) - onionExitHeader
}

// MaxOnionFastPayload is the largest payload SendOnion carries to a
// rendezvous over relays fast relays: every relay's layer also names the
// route's pass there.
func MaxOnionFastPayload(relays int) int {
	forward := make([]int, relays)
	for i := range forward {
		forward[i] = fastHopSize
	}
	return onion.MaxExitPayload(forward) - onionExitHeader
}
