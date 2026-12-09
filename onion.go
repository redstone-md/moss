package moss

import (
	"time"

	"github.com/redstone-md/moss/internal/mesh"
)

// OnionRelayConfig is the owner's consent to relay other people's onion
// traffic and the bandwidth budget for it (KiB/s, 256 when zero). The zero
// value, and a Config without it, relays nothing.
type OnionRelayConfig = mesh.OnionRelayConfig

// FastRelayConfig makes a consenting relay a fast relay: it pins a Privacy
// Pass issuer and carries a route that spends one of its tokens on a budget
// of its own.
type FastRelayConfig = mesh.FastRelayConfig

// OnionRouteOptions chooses an onion route's relays: Hops of them (2 when
// zero, at most 3) picked from consenting relays, or Relays named in order.
// Tokens, one per relay, make a rendezvous route run through fast relays.
// A route kind refuses an option it cannot use with ErrOnionOptionInvalid.
type OnionRouteOptions = mesh.OnionRouteOptions

// OnionHopError names the hop that broke a route and why. Hop counts from 1;
// relays are 1..Relays and Relays+1 is the target.
type OnionHopError = mesh.OnionHopError

// OnionFailure says why a hop failed.
type OnionFailure = mesh.OnionFailure

const (
	OnionHopUnreachable = mesh.OnionHopUnreachable
	OnionRelayRefused   = mesh.OnionRelayRefused
	OnionRelayOverLimit = mesh.OnionRelayOverLimit
	// OnionRelayTokenRefused: a fast relay refused the route's token.
	OnionRelayTokenRefused = mesh.OnionRelayTokenRefused

	MinOnionRelays = mesh.MinOnionRelays
	MaxOnionRelays = mesh.MaxOnionRelays

	// EventOnionRouteFailed is the event a broken open route reports.
	EventOnionRouteFailed = mesh.EventOnionRouteFailed
)

var (
	ErrOnionNoRoute         = mesh.ErrOnionNoRoute
	ErrOnionNotOpen         = mesh.ErrOnionNotOpen
	ErrOnionTimeout         = mesh.ErrOnionTimeout
	ErrOnionPayloadTooLarge = mesh.ErrOnionPayloadTooLarge
	// ErrOnionOptionInvalid means an option is malformed or does not apply
	// to the route or rendezvous being opened.
	ErrOnionOptionInvalid = mesh.ErrOnionOptionInvalid
)

// MaxOnionPayload is the largest SendOnion payload over relays relays.
func MaxOnionPayload(relays int) int {
	return mesh.MaxOnionPayload(relays)
}

// MaxOnionFastPayload is the largest SendOnion payload over a rendezvous
// route through relays fast relays.
func MaxOnionFastPayload(relays int) int {
	return mesh.MaxOnionFastPayload(relays)
}

// OpenOnionRoute builds an onion route to peerID through consenting relays
// and confirms it with the target before returning. No relay learns both
// this node and the target, and this node never contacts the target. The
// error names a failed hop (*OnionHopError), or is ErrOnionNoRoute or
// ErrOnionTimeout.
func (n *Node) OpenOnionRoute(peerID string, opts OnionRouteOptions, timeout time.Duration) error {
	return n.inner.OpenOnionRoute(peerID, opts, timeout)
}

// SendOnion sends payload over the open route to peerID without waiting for
// delivery. The target receives it on its packet callback under this node's
// id. Once a hop reports a failure, the next call returns it and the route
// must be reopened.
func (n *Node) SendOnion(peerID string, payload []byte) error {
	return n.inner.SendOnion(peerID, payload)
}

// CloseOnionRoute forgets the route to peerID.
func (n *Node) CloseOnionRoute(peerID string) {
	n.inner.CloseOnionRoute(peerID)
}

// SetOnionRelay changes the relay consent and budget at runtime. It refuses
// an operator name over 64 bytes, which peers would drop from the advert.
func (n *Node) SetOnionRelay(relay OnionRelayConfig) error {
	return n.inner.SetOnionRelay(relay)
}

// OnionRelay returns the current relay consent and budget.
func (n *Node) OnionRelay() OnionRelayConfig {
	return n.inner.OnionRelay()
}

// OnionRendezvousOptions chooses the relay a rendezvous waits at: never the
// relay of the other end's address in Avoid, nor any relay of its subnet
// when this node knows its address, nor with DistinctOperators any relay of
// its operator. FastIssuer, the issuer key id of the caller's tokens, puts
// relays that redeem them first among those it tries; when those fail it
// may wait at one that does not.
type OnionRendezvousOptions = mesh.OnionRendezvousOptions

// OnionRelayInfo names one relay of an open route and its declared operator.
type OnionRelayInfo = mesh.OnionRelayInfo

// ErrOnionAddressInvalid means a rendezvous address does not parse.
var ErrOnionAddressInvalid = mesh.ErrOnionAddressInvalid

// MaxOnionRendezvousPayload is the largest SendOnion payload to a
// rendezvous over relays relays.
func MaxOnionRendezvousPayload(relays int) int {
	return mesh.MaxOnionRendezvousPayload(relays)
}

// OpenOnionRendezvous registers a fresh mailbox, under an id and an onion
// key used nowhere else, at a consenting relay this node keeps a session
// with, and returns the address the other end of a call opens a route to.
// Neither the address nor the packets sent to it name this node.
func (n *Node) OpenOnionRendezvous(opts OnionRendezvousOptions, timeout time.Duration) (string, error) {
	return n.inner.OpenOnionRendezvous(opts, timeout)
}

// CloseOnionRendezvous forgets the rendezvous at address.
func (n *Node) CloseOnionRendezvous(address string) {
	n.inner.CloseOnionRendezvous(address)
}

// RetireOnionRendezvous closes the rendezvous this node opened at address
// and retires its relay for a retirement window: it stops being the relay
// this node's rendezvous return to and goes last among those they wait at.
// A host calls it when a call through that rendezvous went silent, so the
// call reopens at another relay when one is known. An address this node
// does not hold is refused with ErrOnionNoRoute and changes nothing.
// Retiring never stops a rendezvous from opening: with every relay retired
// it waits at the one whose retirement ends soonest.
func (n *Node) RetireOnionRendezvous(address string) error {
	return n.inner.RetireOnionRendezvous(address)
}

// OpenOnionRendezvousRoute builds and confirms a route from this node's
// rendezvous at local to the other end's at remote: through local's relay,
// an optional middle relay, and remote's relay. The route is kept under
// remote's mailbox id, the first field of its address, which is also the
// sender id the other end's packets arrive under.
func (n *Node) OpenOnionRendezvousRoute(local, remote string, opts OnionRouteOptions, timeout time.Duration) error {
	return n.inner.OpenOnionRendezvousRoute(local, remote, opts, timeout)
}

// OnionRouteRelays returns the relays of the open route to peerID in order,
// each with the operator its advert declares.
func (n *Node) OnionRouteRelays(peerID string) ([]OnionRelayInfo, bool) {
	return n.inner.OnionRouteRelays(peerID)
}
