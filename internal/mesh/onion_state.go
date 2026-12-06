package mesh

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"sync"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
	"github.com/redstone-md/moss/internal/onion"
)

// onionLegWindow bounds the per-packet state kept for replies, on the sender
// and on every relay. A reply for a packet older than the window is dropped.
const onionLegWindow = 4096

// onionDialSlots bounds the relay goroutines dialing a next hop at once.
const onionDialSlots = 8

// onionState is a node's onion-routing state: its key, the owner's relay
// consent and budget, the routes it opened, and the reply paths of packets in
// flight. It has its own lock and never takes the node lock while holding it.
type onionState struct {
	key       *onion.Key
	dials     chan struct{}
	directory *onionDirectory
	// fast is set on a fast relay, from the node's config only.
	fast *fastRelay
	// fastAuthority is the pinned key that certifies fast relays; nil
	// trusts none.
	fastAuthority ed25519.PublicKey

	mu        sync.Mutex
	relay     OnionRelayConfig
	bucket    *nat.TokenBucket
	local     onionAdvert
	routes    map[string]*onionRoute
	sent      *legTable[*onionSent]
	forwarded *legTable[*onionForward]
	tap       func(onionTapEvent)

	// rendezvous are the mailboxes this node holds, by mailbox id; guard is
	// the relay the last one waited at.
	rendezvous map[string]*onionRendezvous
	guard      string
	// mailboxes are the ones this node holds as a relay for others.
	mailboxes *legTable[*onionMailbox]
	// acks wait for relays' answers to this node's mailbox registrations.
	acks map[string]chan byte
}

// onionSent is the sender's memory of one packet: how to open its reply.
// done is set for a route probe that waits for the target's confirmation.
type onionSent struct {
	circuit *onion.Circuit
	route   *onionRoute
	done    chan error
}

// onionForward is a relay's way back for one forwarded packet.
type onionForward struct {
	prev    string
	prevLeg string
	next    string
	ret     *onion.Return
}

// onionTapEvent is what a relay saw of one packet. Tests read it to prove a
// relay cannot name both ends of a route.
type onionTapEvent struct {
	prev   string
	next   string
	env    gossip.Envelope
	peeled []byte
}

func newOnionState(seed []byte, relay OnionRelayConfig, fastAuthority string) (*onionState, error) {
	key, err := onion.DeriveKey(seed)
	if err != nil {
		return nil, err
	}
	fast, err := newFastRelay(relay.Fast)
	if err != nil {
		return nil, err
	}
	authority, err := parseFastAuthority(fastAuthority)
	if err != nil {
		return nil, err
	}
	state := &onionState{
		key:           key,
		fast:          fast,
		fastAuthority: authority,
		dials:         make(chan struct{}, onionDialSlots),
		directory:     newOnionDirectory(),
		routes:        make(map[string]*onionRoute),
		sent:          newLegTable[*onionSent](onionLegWindow),
		forwarded:     newLegTable[*onionForward](onionLegWindow),
		rendezvous:    make(map[string]*onionRendezvous),
		mailboxes:     newLegTable[*onionMailbox](onionMailboxLimit),
		acks:          make(map[string]chan byte),
	}
	state.setRelay(relay)
	return state, nil
}

func (s *onionState) setRelay(relay OnionRelayConfig) {
	if relay.MaxBandwidthKBPS <= 0 {
		relay.MaxBandwidthKBPS = defaultOnionRelayKBPS
	}
	rate := relay.MaxBandwidthKBPS * 1024
	s.mu.Lock()
	defer s.mu.Unlock()
	s.relay = relay
	s.bucket = nat.NewTokenBucket(rate, rate)
}

// localAdvert is this node's current signed advert.
func (s *onionState) localAdvert() onionAdvert {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.local
}

func (s *onionState) setLocalAdvert(advert onionAdvert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.local = advert
}

func (s *onionState) relayConfig() OnionRelayConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.relay
}

// admit decides whether this relay passes size more bytes on for hop: its
// owner must consent, the owner's budget caps all onion forwarding, and a
// fast hop must also fit its route's own pass. The owner's budget comes
// first, so a relay over it refuses a probe before spending its token. A
// refusal comes with the reply code that answers the previous hop.
func (s *onionState) admit(hop onionHop, size int) (refusal onionReply, ok bool) {
	s.mu.Lock()
	consented, owner := s.relay.Enabled, s.bucket
	s.mu.Unlock()
	switch {
	case !consented:
		return onionReplyRefused, false
	case !owner.Allow(size):
		return onionReplyOverLimit, false
	case hop.fast:
		return s.fast.admit(hop, size)
	}
	return 0, true
}

// withinOwnerLimit takes size bytes from the owner's budget for onion
// traffic and reports whether it had them.
func (s *onionState) withinOwnerLimit(size int) bool {
	s.mu.Lock()
	owner := s.bucket
	s.mu.Unlock()
	return owner.Allow(size)
}

// withDialSlot runs work on a goroutine of its own holding one of the
// relay's dial slots, and reports false without running it when none is
// free.
func (s *onionState) withDialSlot(work func()) bool {
	select {
	case s.dials <- struct{}{}:
	default:
		return false
	}
	go func() {
		defer func() { <-s.dials }()
		work()
	}()
	return true
}

func (s *onionState) setTap(tap func(onionTapEvent)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tap = tap
}

func (s *onionState) currentTap() func(onionTapEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tap
}

// keepRendezvous holds rendezvous and makes its relay the guard.
func (s *onionState) keepRendezvous(rendezvous *onionRendezvous) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rendezvous[rendezvous.address.mailbox] = rendezvous
	s.guard = rendezvous.address.relay
}

func (s *onionState) dropRendezvous(mailbox string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.rendezvous, mailbox)
}

func (s *onionState) rendezvousAt(mailbox string) *onionRendezvous {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rendezvous[mailbox]
}

func (s *onionState) currentGuard() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.guard
}

func (s *onionState) awaitMailboxAck(request string) chan byte {
	answer := make(chan byte, 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acks[request] = answer
	return answer
}

func (s *onionState) forgetMailboxAck(request string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.acks, request)
}

func (s *onionState) answerMailbox(request string, code byte) {
	s.mu.Lock()
	answer := s.acks[request]
	s.mu.Unlock()
	if answer != nil {
		select {
		case answer <- code:
		default:
		}
	}
}

// newLegID names one link of one packet. Every hop draws its own, so the ids
// on two links of a route have nothing in common.
func newLegID() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}

// legTable is a bounded map from leg id to per-packet state: once full, the
// oldest entry makes room for the newest.
type legTable[V any] struct {
	mu      sync.Mutex
	entries map[string]V
	order   []string
	next    int
	limit   int
}

func newLegTable[V any](limit int) *legTable[V] {
	return &legTable[V]{entries: make(map[string]V), limit: limit}
}

func (t *legTable[V]) put(id string, value V) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.order) < t.limit {
		t.order = append(t.order, id)
	} else {
		delete(t.entries, t.order[t.next])
		t.order[t.next] = id
		t.next = (t.next + 1) % t.limit
	}
	t.entries[id] = value
}

// get returns the entry for id, leaving it in place.
func (t *legTable[V]) get(id string) (V, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	value, ok := t.entries[id]
	return value, ok
}

// take removes and returns the entry for id when accept approves it.
func (t *legTable[V]) take(id string, accept func(V) bool) (V, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	value, ok := t.entries[id]
	if !ok || !accept(value) {
		var zero V
		return zero, false
	}
	delete(t.entries, id)
	return value, true
}
