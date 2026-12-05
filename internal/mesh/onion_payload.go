package mesh

import "github.com/redstone-md/moss/internal/onion"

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
