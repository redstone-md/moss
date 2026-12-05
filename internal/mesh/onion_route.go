package mesh

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/onion"
)

// Onion routes run through MinOnionRelays to MaxOnionRelays relays. One relay
// would see both ends, so a route never has fewer than two.
const (
	MinOnionRelays     = 2
	MaxOnionRelays     = 3
	DefaultOnionRelays = MinOnionRelays
)

// onionWireSize is the size of every onion packet on the wire.
const onionWireSize = onion.PacketSize

// Exit payload kinds: a probe asks the target to confirm the route, data is
// delivered to the application.
const (
	onionKindProbe byte = 1
	onionKindData  byte = 2
)

// The exit payload is kind || sender id || signature || data. The sender's
// Ed25519 signature over the target id, kind and data proves the sender id to
// the target; it sits in the innermost layer, which only the target opens.
const (
	onionSenderEnd  = 1 + 32
	onionExitHeader = onionSenderEnd + ed25519.SignatureSize
)

// onionExitLabel separates exit signatures from every other Moss signature.
const onionExitLabel = "moss/onion-exit/v1\x00"

var (
	// ErrOnionNoRoute means the directory cannot build the requested route:
	// too few consenting relays, or no onion key known for a hop or target.
	ErrOnionNoRoute = errors.New("onion route unavailable")
	// ErrOnionNotOpen means SendOnion was called without an open route.
	ErrOnionNotOpen = errors.New("no open onion route to this peer")
	// ErrOnionTimeout means the target did not confirm the route in time.
	ErrOnionTimeout = errors.New("onion route not confirmed by the target in time")
	// ErrOnionPayloadTooLarge means the payload exceeds MaxOnionPayload.
	ErrOnionPayloadTooLarge = errors.New("onion payload exceeds the packet capacity")
	// ErrOnionOptionInvalid means a caller's option is malformed, or names
	// something the kind of route or rendezvous it opens cannot use.
	ErrOnionOptionInvalid = errors.New("onion option invalid")
)

// OnionFailure says why a hop of an onion route failed.
type OnionFailure int

const (
	// OnionHopUnreachable: the hop could not be reached by the one before it.
	OnionHopUnreachable OnionFailure = iota + 1
	// OnionRelayRefused: the relay's owner has not consented to relaying.
	OnionRelayRefused
	// OnionRelayOverLimit: the relay is over its bandwidth limit.
	OnionRelayOverLimit
	// OnionRelayTokenRefused: a fast relay refused the route's token, one
	// it was handed before or not its issuer's, or no longer knows its pass.
	OnionRelayTokenRefused
)

func (f OnionFailure) String() string {
	switch f {
	case OnionHopUnreachable:
		return "unreachable"
	case OnionRelayRefused:
		return "refuses to relay"
	case OnionRelayOverLimit:
		return "over its bandwidth limit"
	case OnionRelayTokenRefused:
		return "refused the token"
	}
	return "failed"
}

// OnionHopError names the hop that broke a route. Hop counts from 1 along
// the route; relays are 1..Relays and the target is Relays+1.
type OnionHopError struct {
	Hop    int
	Relays int
	Reason OnionFailure
}

func (e *OnionHopError) Error() string {
	if e.Hop > e.Relays {
		return fmt.Sprintf("onion target %s", e.Reason)
	}
	return fmt.Sprintf("onion relay %d of %d %s", e.Hop, e.Relays, e.Reason)
}

// OnionRouteOptions chooses the relays of a route. Relays, when set, names
// them in order; otherwise Hops consenting relays (DefaultOnionRelays when
// zero) are picked from the directory, preferring a connected first relay.
// With DistinctOperators, named or picked, no two relays and the target
// share an operator.
//
// Tokens, on a rendezvous route, holds one Privacy Pass token per relay in
// route order: every relay must then be a fast relay, each spends its token
// when the route opens and carries the route on a pass of its own, inside
// its owner's limit for all onion traffic.
type OnionRouteOptions struct {
	Hops              int
	Relays            []string
	DistinctOperators bool
	Tokens            [][]byte
}

// onionRoute is one open route: its relays in order and the onion keys of
// every layer, the target's last. err is set once a hop reports a failure.
// A route to a rendezvous names its target as a mailbox in the last relay's
// layer and signs with the sender's mailbox key (signer) instead of the
// node's identity.
type onionRoute struct {
	target  string
	relays  []string
	keys    [][]byte
	signer  ed25519.PrivateKey
	mailbox bool
	// fast holds the tokens and passes of a route through fast relays.
	fast *fastRoute
	err  error
}

// OpenOnionRoute builds a route to target and confirms it end to end: the
// target answers a probe sealed for it alone. On success the route replaces
// any previous one to target and carries SendOnion traffic until a hop fails
// or CloseOnionRoute. A failure names the hop (*OnionHopError), or is
// ErrOnionNoRoute or ErrOnionTimeout. The target is never contacted directly.
func (n *Node) OpenOnionRoute(target string, opts OnionRouteOptions, timeout time.Duration) error {
	return n.NoteError(n.openOnionRoute(target, opts, timeout))
}

func (n *Node) openOnionRoute(target string, opts OnionRouteOptions, timeout time.Duration) error {
	if len(opts.Tokens) > 0 {
		return fmt.Errorf("%w: tokens buy rendezvous routes only", ErrOnionNoRoute)
	}
	route, err := n.buildOnionRoute(target, opts)
	if err != nil {
		return err
	}
	return n.confirmOnionRoute(route, timeout)
}

// confirmOnionRoute sends a probe over route and, once its target answers,
// keeps the route for SendOnion.
func (n *Node) confirmOnionRoute(route *onionRoute, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = n.config.HandshakeTimeout()
	}
	deadline := time.Now().Add(timeout)
	if !n.tryDirectConnect(route.relays[0], timeout) {
		return &OnionHopError{Hop: 1, Relays: len(route.relays), Reason: OnionHopUnreachable}
	}
	n.preferOnionStream(route.relays[0])
	done := make(chan error, 1)
	if err := n.sendOnionPacket(route, n.onionExit(route, onionKindProbe, nil), done); err != nil {
		return err
	}
	wait := time.NewTimer(time.Until(deadline))
	defer wait.Stop()
	var err error
	select {
	case err = <-done:
	case <-wait.C:
		err = ErrOnionTimeout
	}
	if err != nil {
		return err
	}
	n.onion.mu.Lock()
	n.onion.routes[route.target] = route
	n.onion.mu.Unlock()
	return nil
}

// SendOnion sends payload over the open route to target without waiting for
// it to arrive. It fails when no route is open or the payload is too large,
// and returns the hop failure once a hop has reported one, closing the route.
func (n *Node) SendOnion(target string, payload []byte) error {
	return n.NoteError(n.sendOnion(target, payload))
}

func (n *Node) sendOnion(target string, payload []byte) error {
	n.onion.mu.Lock()
	route := n.onion.routes[target]
	var broken error
	if route != nil && route.err != nil {
		broken = route.err
		delete(n.onion.routes, target)
	}
	n.onion.mu.Unlock()
	if route == nil {
		return ErrOnionNotOpen
	}
	if broken != nil {
		return broken
	}
	if len(payload) > route.maxPayload() {
		return ErrOnionPayloadTooLarge
	}
	return n.sendOnionPacket(route, n.onionExit(route, onionKindData, payload), nil)
}

// NoteError keeps a failure's text for LastError, which FFI hosts read
// behind the coarse MOSS_ERR_* codes, and returns it.
func (n *Node) NoteError(err error) error {
	if err != nil {
		n.setLastError(err.Error())
	}
	return err
}

// CloseOnionRoute forgets the route to target.
func (n *Node) CloseOnionRoute(target string) {
	n.onion.mu.Lock()
	delete(n.onion.routes, target)
	n.onion.mu.Unlock()
}

// OnionRoute returns the relays of the open route to target, in order.
func (n *Node) OnionRoute(target string) ([]string, bool) {
	n.onion.mu.Lock()
	defer n.onion.mu.Unlock()
	route := n.onion.routes[target]
	if route == nil || route.err != nil {
		return nil, false
	}
	return slices.Clone(route.relays), true
}

// OnionRelayInfo names one relay of an open route and who runs it.
type OnionRelayInfo struct {
	ID       string `json:"id"`
	Operator string `json:"operator"`
}

// OnionRouteRelays returns the relays of the open route to target, in order,
// each with the operator its advert declares ("" for none).
func (n *Node) OnionRouteRelays(target string) ([]OnionRelayInfo, bool) {
	relays, ok := n.OnionRoute(target)
	if !ok {
		return nil, false
	}
	directory := n.onion.directory.snapshot()
	infos := make([]OnionRelayInfo, len(relays))
	for i, id := range relays {
		infos[i] = OnionRelayInfo{ID: id, Operator: directory[id].Operator}
	}
	return infos, true
}

func (n *Node) buildOnionRoute(target string, opts OnionRouteOptions) (*onionRoute, error) {
	directory := n.onion.directory.snapshot()
	targetAdvert, ok := directory[target]
	if !ok {
		return nil, fmt.Errorf("%w: no onion key known for the target", ErrOnionNoRoute)
	}
	relays := slices.Clone(opts.Relays)
	if len(relays) == 0 {
		var err error
		if relays, err = n.pickOnionRelays(target, opts, directory); err != nil {
			return nil, err
		}
	}
	if err := n.checkOnionRelays(target, relays); err != nil {
		return nil, err
	}
	if opts.DistinctOperators {
		if err := checkDistinctOperators(directory, append(slices.Clone(relays), target)); err != nil {
			return nil, err
		}
	}
	return newOnionRoute(directory, target, relays, targetAdvert.Key)
}

// newOnionRoute is a route to target through relays, sealed for the onion
// key directory holds for each relay and for targetKey last.
func newOnionRoute(directory map[string]onionAdvert, target string, relays []string, targetKey []byte) (*onionRoute, error) {
	route := &onionRoute{target: target, relays: relays, keys: make([][]byte, 0, len(relays)+1)}
	for _, relay := range relays {
		advert, ok := directory[relay]
		if !ok {
			return nil, fmt.Errorf("%w: no onion key known for relay %s", ErrOnionNoRoute, shortPeerID(relay))
		}
		route.keys = append(route.keys, advert.Key)
	}
	route.keys = append(route.keys, targetKey)
	return route, nil
}

// relayCount is how many relays opts asks for: Hops, DefaultOnionRelays
// when zero.
func (o OnionRouteOptions) relayCount() (int, error) {
	if o.Hops == 0 {
		return DefaultOnionRelays, nil
	}
	return o.Hops, checkRelayCount(o.Hops)
}

func checkRelayCount(count int) error {
	if count < MinOnionRelays || count > MaxOnionRelays {
		return fmt.Errorf("%w: a route has %d to %d relays, not %d", ErrOnionNoRoute, MinOnionRelays, MaxOnionRelays, count)
	}
	return nil
}

func (n *Node) checkOnionRelays(target string, relays []string) error {
	if err := checkRelayCount(len(relays)); err != nil {
		return err
	}
	seen := map[string]bool{n.localPeerID(): true, target: true}
	for _, relay := range relays {
		if seen[relay] {
			return fmt.Errorf("%w: relay %s repeats an end or another relay", ErrOnionNoRoute, shortPeerID(relay))
		}
		seen[relay] = true
	}
	return nil
}

// pickOnionRelays draws the relays opts asks for at random. The first is a
// relay this node is already connected to when there is one, so the
// sender's address is shown to as few relays as possible; the rest are drawn
// from all other consenting relays alike. With DistinctOperators none shares
// an operator with the target or another relay.
func (n *Node) pickOnionRelays(target string, opts OnionRouteOptions, directory map[string]onionAdvert) ([]string, error) {
	hops, err := opts.relayCount()
	if err != nil {
		return nil, err
	}
	targetOperator := operatorIn(directory, target)
	candidates := n.consentingRelays(directory, func(id string, advert onionAdvert) bool {
		return id == target || (opts.DistinctOperators && advert.operatorOf() == targetOperator)
	})
	if len(candidates) < hops {
		return nil, fmt.Errorf("%w: %d consenting relays known, %d needed", ErrOnionNoRoute, len(candidates), hops)
	}
	first := candidates[0]
	rest, err := n.pickMiddleRelays(directory, hops-1, []string{first, target}, opts.DistinctOperators, nil)
	if err != nil {
		return nil, err
	}
	return append([]string{first}, rest...), nil
}

// onionExit builds the payload route's target opens, signed for it by this
// node, or by its mailbox on a route between rendezvous.
func (n *Node) onionExit(route *onionRoute, kind byte, data []byte) []byte {
	signed := onionExitSigned(decodePeerID(route.target), kind, data)
	sender, signature := n.identity.PublicKeyBytes(), []byte(nil)
	if route.signer != nil {
		sender = route.signer.Public().(ed25519.PublicKey)
		signature = ed25519.Sign(route.signer, signed)
	} else {
		signature = n.identity.Sign(signed)
	}
	exit := make([]byte, 0, onionExitHeader+len(data))
	exit = append(append(append(exit, kind), sender...), signature...)
	return append(exit, data...)
}

// onionExitSigned is the message an exit signature covers.
func onionExitSigned(target [32]byte, kind byte, data []byte) []byte {
	signed := make([]byte, 0, len(onionExitLabel)+33+len(data))
	signed = append(append(append(signed, onionExitLabel...), target[:]...), kind)
	return append(signed, data...)
}

// sendOnionPacket seals exit over route and hands the packet to the first
// relay. done, when set, receives the outcome the route's reply reports.
func (n *Node) sendOnionPacket(route *onionRoute, exit []byte, done chan error) error {
	layers := make([]onion.Layer, 0, len(route.keys))
	for i := range route.relays {
		layers = append(layers, onion.Layer{Key: route.keys[i], Payload: route.hop(i, done != nil).encode()})
	}
	layers = append(layers, onion.Layer{Key: route.keys[len(route.relays)], Payload: exit})
	packet, circuit, err := onion.Seal(layers)
	if err != nil {
		return err
	}
	leg := newLegID()
	n.onion.sent.put(leg, &onionSent{circuit: circuit, route: route, done: done})
	n.mu.RLock()
	first := n.peers[route.relays[0]]
	n.mu.RUnlock()
	if first == nil || !n.sendOrEnqueue(first, gossip.Envelope{Type: gossip.TypeOnion, RequestID: leg, Payload: packet}) {
		failure := &OnionHopError{Hop: 1, Relays: len(route.relays), Reason: OnionHopUnreachable}
		n.failOnionRoute(route, failure)
		return failure
	}
	return nil
}

// failOnionRoute marks route broken and, when it is an open route, tells the
// application once. A probe's failure reaches its caller instead.
func (n *Node) failOnionRoute(route *onionRoute, failure *OnionHopError) {
	n.onion.mu.Lock()
	first := route.err == nil
	if first {
		route.err = failure
	}
	open := n.onion.routes[route.target] == route
	n.onion.mu.Unlock()
	if first && open {
		n.enqueueEvent(EventOnionRouteFailed, map[string]any{
			"peer_id": route.target,
			"hop":     failure.Hop,
			"relays":  failure.Relays,
			"reason":  failure.Reason.String(),
		})
	}
}
