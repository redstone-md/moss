package mesh

import "github.com/redstone-md/moss/internal/onion"

// A relay's layer names where the packet goes next, in one of three forms:
//
//	next id (32 bytes)                                  a node
//	onionMailboxHop || mailbox id                       a mailbox this relay holds
//	onionFastHop || kind || next id || pass [|| token]  a hop paid for at a fast relay
//
// kind is fastHopNode or fastHopMailbox. The token buys the pass and rides
// only the route's probe. Every relay gets a pass of its own, drawn at
// random, so passes on two links of a route have nothing in common.
const (
	onionMailboxHop byte = 1
	onionFastHop    byte = 2
	fastHopNode     byte = 0
	fastHopMailbox  byte = 1
	passSize             = 16
	fastHopSize          = 2 + 32 + passSize
)

// onionHop is what one relay's layer asks of it.
type onionHop struct {
	next    [32]byte
	mailbox bool
	fast    bool
	pass    [passSize]byte
	token   []byte
}

// parseOnionHop reads a relay layer written by encode.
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

// encode writes the layer parseOnionHop reads.
func (h onionHop) encode() []byte {
	switch {
	case h.fast:
		kind := fastHopNode
		if h.mailbox {
			kind = fastHopMailbox
		}
		layer := make([]byte, 0, fastHopSize+len(h.token))
		layer = append(append(append(layer, onionFastHop, kind), h.next[:]...), h.pass[:]...)
		return append(layer, h.token...)
	case h.mailbox:
		return append([]byte{onionMailboxHop}, h.next[:]...)
	}
	return h.next[:]
}

// hop is what relay i of the route is asked: the next hop, a mailbox at the
// last relay of a route to a rendezvous, and on a fast route the relay's
// pass, plus its token in the probe.
func (r *onionRoute) hop(i int, probe bool) onionHop {
	last := i+1 == len(r.relays)
	next := r.target
	if !last {
		next = r.relays[i+1]
	}
	hop := onionHop{next: decodePeerID(next), mailbox: r.mailbox && last, fast: r.fast != nil}
	if hop.fast {
		hop.pass = r.fast.passes[i]
		if probe {
			hop.token = r.fast.tokens[i]
		}
	}
	return hop
}

// maxPayload is the largest SendOnion payload this route carries: what a
// packet holds beside every relay's layer and the exit header.
func (r *onionRoute) maxPayload() int {
	layers := make([]int, len(r.relays))
	for i := range layers {
		layers[i] = len(r.hop(i, false).encode())
	}
	return onion.MaxExitPayload(layers) - onionExitHeader
}

// MaxOnionPayload is the largest payload SendOnion carries over relays relays.
func MaxOnionPayload(relays int) int {
	return (&onionRoute{relays: make([]string, relays)}).maxPayload()
}

// MaxOnionRendezvousPayload is the largest payload SendOnion carries to a
// rendezvous over relays relays: the last relay's layer names a mailbox.
func MaxOnionRendezvousPayload(relays int) int {
	return (&onionRoute{relays: make([]string, relays), mailbox: true}).maxPayload()
}

// MaxOnionFastPayload is the largest payload SendOnion carries to a
// rendezvous over relays fast relays: every relay's layer also names the
// route's pass there.
func MaxOnionFastPayload(relays int) int {
	fast := &fastRoute{passes: make([][passSize]byte, relays)}
	return (&onionRoute{relays: make([]string, relays), mailbox: true, fast: fast}).maxPayload()
}
