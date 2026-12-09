package mesh

import (
	"crypto/ed25519"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/onion"
)

// A rendezvous lets two nodes reach each other over onion routes without
// either learning where the other runs, the way a Tor onion service and its
// client meet. Each end registers a mailbox at a consenting relay it chose
// and keeps its session to that relay. The mailbox has a fresh Ed25519 id
// and a fresh onion key, so neither appears in the overlay, the peer table
// or the onion directory. The address an end hands its peer names only the
// mailbox, its relay and its key. The peer seals packets through its own
// relay to that relay, whose layer names the mailbox; the relay passes them
// down the registering session and never dials anyone for a mailbox.

// onionMailboxLimit bounds the mailboxes one relay holds for everyone.
const onionMailboxLimit = 1024

// onionMailboxLabel separates mailbox registrations from every other
// signature a mailbox key could make.
const onionMailboxLabel = "moss/onion-mailbox/v1\x00"

// Mailbox registration answers.
const (
	onionMailboxAccepted byte = iota
	onionMailboxRefused
)

// onionRendezvousAttempts bounds the relays one OpenOnionRendezvous tries.
const onionRendezvousAttempts = 3

// ErrOnionAddressInvalid means a rendezvous address does not parse.
var ErrOnionAddressInvalid = errors.New("onion rendezvous address is malformed")

// OnionRendezvousOptions chooses the relay a rendezvous waits at. Avoid is
// the other end's rendezvous address: its relay is never chosen, so no relay
// holds both ends' sessions, nor any relay of its subnet when this node
// knows its address (see routeSpread), nor with DistinctOperators any relay
// of its operator.
type OnionRendezvousOptions struct {
	Avoid             string
	DistinctOperators bool
	// FastIssuer is the issuer key id of the tokens the caller holds: the
	// rendezvous then tries relays that advertise they redeem them first,
	// in random order, so a paid route can end there; when those fail it
	// may wait at another (onionRendezvousAttempts bounds the tries).
	// Without it, fast relays get no preference.
	FastIssuer []byte
}

// rendezvousAddress is what one end of a rendezvous tells the other:
// "<mailbox>.<relay>.<key>" in hex. The mailbox is also the sender id the
// other end's packets arrive under, and the name routes to it are kept by.
type rendezvousAddress struct {
	mailbox string
	relay   string
	key     []byte
}

func (a rendezvousAddress) String() string {
	return a.mailbox + "." + a.relay + "." + hex.EncodeToString(a.key)
}

func parseRendezvousAddress(text string) (rendezvousAddress, error) {
	parts := strings.Split(text, ".")
	if len(parts) != 3 || !isPeerID(parts[0]) || !isPeerID(parts[1]) {
		return rendezvousAddress{}, ErrOnionAddressInvalid
	}
	key, err := hex.DecodeString(parts[2])
	if err != nil || !onion.ValidPublic(key) {
		return rendezvousAddress{}, ErrOnionAddressInvalid
	}
	return rendezvousAddress{mailbox: parts[0], relay: parts[1], key: key}, nil
}

func isPeerID(text string) bool {
	raw, err := hex.DecodeString(text)
	return err == nil && len(raw) == 32 && text == strings.ToLower(text)
}

// onionRendezvous is one mailbox this node holds: the keys the other end's
// packets are sealed and signed for, and the relay that holds it.
type onionRendezvous struct {
	address rendezvousAddress
	signer  ed25519.PrivateKey
	key     *onion.Key
}

func newOnionRendezvous(relay string) (*onionRendezvous, error) {
	public, signer, err := ed25519.GenerateKey(crand.Reader)
	if err != nil {
		return nil, err
	}
	seed := make([]byte, 32)
	if _, err := crand.Read(seed); err != nil {
		return nil, err
	}
	key, err := onion.DeriveKey(seed)
	if err != nil {
		return nil, err
	}
	address := rendezvousAddress{mailbox: hex.EncodeToString(public), relay: relay, key: key.Public()}
	return &onionRendezvous{address: address, signer: signer, key: key}, nil
}

// onionMailbox is a relay's way to the end that registered a mailbox: the
// session it came over, which must still be the live one.
type onionMailbox struct {
	owner *peerConn
}

func onionMailboxSigned(relay, mailbox string) []byte {
	return []byte(onionMailboxLabel + relay + "\x00" + mailbox)
}

// OpenOnionRendezvous registers a fresh mailbox at a consenting relay and
// returns its address, for the other end of a call to open a route to. The
// relay is the one the last rendezvous used when it still qualifies, so a
// peer who opens many rendezvous with this node cannot redraw it at will.
func (n *Node) OpenOnionRendezvous(opts OnionRendezvousOptions, timeout time.Duration) (string, error) {
	address, err := n.openOnionRendezvous(opts, timeout)
	return address, n.NoteError(err)
}

func (n *Node) openOnionRendezvous(opts OnionRendezvousOptions, timeout time.Duration) (string, error) {
	if timeout <= 0 {
		timeout = n.config.HandshakeTimeout()
	}
	deadline := time.Now().Add(timeout)
	var avoid *rendezvousAddress
	if opts.Avoid != "" {
		parsed, err := parseRendezvousAddress(opts.Avoid)
		if err != nil {
			return "", err
		}
		avoid = &parsed
	}
	candidates := n.rendezvousRelays(avoid, opts.DistinctOperators, opts.FastIssuer)
	if len(candidates) == 0 {
		return "", fmt.Errorf("%w: no consenting relay to wait at", ErrOnionNoRoute)
	}
	for _, relay := range candidates[:min(len(candidates), onionRendezvousAttempts)] {
		if time.Until(deadline) <= 0 || !n.reachOwnRelay(relay, time.Until(deadline)) {
			continue
		}
		rendezvous, err := newOnionRendezvous(relay)
		if err != nil {
			return "", err
		}
		if n.registerMailbox(rendezvous, time.Until(deadline)) {
			n.onion.rendezvous.keep(rendezvous)
			return rendezvous.address.String(), nil
		}
	}
	return "", fmt.Errorf("%w: no relay took the rendezvous", ErrOnionNoRoute)
}

// CloseOnionRendezvous forgets the mailbox at address. Packets still sealed
// for it no longer open; its relay drops the entry with the session or when
// newer mailboxes need the room.
func (n *Node) CloseOnionRendezvous(address string) {
	if parsed, err := parseRendezvousAddress(address); err == nil {
		n.onion.rendezvous.drop(parsed.mailbox)
	}
}

// rendezvousRelays lists consenting relays to wait at, best first: the
// sticky guard, then the rest as consentingRelays orders them. With
// fastIssuer, relays that advertise they redeem its tokens come first,
// shuffled among themselves; a relay's fast claim changes nothing else.
// Relays this node retired go last whatever else they are.
func (n *Node) rendezvousRelays(avoid *rendezvousAddress, distinct bool, fastIssuer []byte) []string {
	directory := n.onion.directory.snapshot()
	spread := n.newRouteSpread(directory, distinct)
	if avoid != nil {
		spread.hold(avoid.relay, true)
	}
	ordered := n.consentingRelays(directory, func(id string, _ onionAdvert) bool {
		return avoid != nil && (id == avoid.relay || spread.clashes(id))
	})
	if guard := n.onion.rendezvous.currentGuard(); slices.Contains(ordered, guard) {
		ordered = slices.Concat([]string{guard}, slices.DeleteFunc(ordered, func(id string) bool { return id == guard }))
	}
	if fastIssuer != nil {
		isFast := func(id string) bool { return directory[id].fastFor(fastIssuer) }
		fast := slices.DeleteFunc(slices.Clone(ordered), func(id string) bool { return !isFast(id) })
		shuffleIDs(fast)
		ordered = slices.Concat(fast, slices.DeleteFunc(ordered, isFast))
	}
	return n.onion.rendezvous.demoteRetired(ordered)
}

// registerMailbox asks rendezvous's relay to hold its mailbox and waits for
// the answer.
func (n *Node) registerMailbox(rendezvous *onionRendezvous, timeout time.Duration) bool {
	relay, mailbox := rendezvous.address.relay, rendezvous.address.mailbox
	peer := n.peerByID(relay)
	if peer == nil {
		return false
	}
	request := newLegID()
	answer := n.onion.rendezvous.awaitAck(request)
	defer n.onion.rendezvous.forgetAck(request)
	env := gossip.Envelope{
		Type:      gossip.TypeOnionMailbox,
		RequestID: request,
		Mailbox:   mailbox,
		Signature: ed25519.Sign(rendezvous.signer, onionMailboxSigned(relay, mailbox)),
	}
	if !n.sendOrEnqueue(peer, env) {
		return false
	}
	wait := time.NewTimer(timeout)
	defer wait.Stop()
	select {
	case code := <-answer:
		return code == onionMailboxAccepted
	case <-wait.C:
		return false
	}
}

// handleOnionMailbox holds a mailbox for the session that proved its key,
// when the owner consented to relay.
func (n *Node) handleOnionMailbox(peer *peerConn, env gossip.Envelope) {
	if peer == nil || env.RequestID == "" || !isPeerID(env.Mailbox) {
		return
	}
	public, _ := hex.DecodeString(env.Mailbox)
	if !ed25519.Verify(public, onionMailboxSigned(n.localPeerID(), env.Mailbox), env.Signature) {
		n.countInbound("__onion_mailbox_unproven__")
		return
	}
	code := onionMailboxRefused
	if n.onion.relayConfig().Enabled && n.onion.withinOwnerLimit(mailboxRegistrationSize(env)) {
		n.onion.mailboxes.put(env.Mailbox, &onionMailbox{owner: peer})
		code = onionMailboxAccepted
	}
	n.sendOrEnqueue(peer, gossip.Envelope{Type: gossip.TypeOnionMailboxAck, RequestID: env.RequestID, Payload: []byte{code}})
}

// mailboxRegistrationSize is what a registration costs the relay's budget:
// the fields it carries.
func mailboxRegistrationSize(env gossip.Envelope) int {
	return len(env.RequestID) + len(env.Mailbox) + len(env.Signature)
}

func (n *Node) handleOnionMailboxAck(env gossip.Envelope) {
	if len(env.Payload) == 1 {
		n.onion.rendezvous.answer(env.RequestID, env.Payload[0])
	}
}

// mailboxOwner returns the live session that registered mailbox, if any.
// An entry whose session has since been replaced is gone with it.
func (n *Node) mailboxOwner(mailbox string) *peerConn {
	entry, ok := n.onion.mailboxes.get(mailbox)
	if !ok {
		return nil
	}
	current := n.peerByID(entry.owner.id)
	if current != entry.owner {
		n.onion.mailboxes.take(mailbox, func(*onionMailbox) bool { return true })
		return nil
	}
	return current
}

// rendezvousEnds is what this node holds as an end of rendezvous: its
// mailboxes by id, the guard relay the last one waited at, the relays it
// retired, oldest first, and the answers its registrations wait for. now
// is the clock retirements run on. It has its own lock.
type rendezvousEnds struct {
	mu      sync.Mutex
	held    map[string]*onionRendezvous
	guard   string
	retired []relayRetirement
	now     func() time.Time
	acks    map[string]chan byte
}

func newRendezvousEnds() *rendezvousEnds {
	return &rendezvousEnds{
		held: make(map[string]*onionRendezvous),
		now:  time.Now,
		acks: make(map[string]chan byte),
	}
}

// keep holds rendezvous and makes its relay the guard, unless the relay was
// retired while the rendezvous was being opened.
func (e *rendezvousEnds) keep(rendezvous *onionRendezvous) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.held[rendezvous.address.mailbox] = rendezvous
	if _, retired := e.retiredUntilLocked(rendezvous.address.relay); !retired {
		e.guard = rendezvous.address.relay
	}
}

func (e *rendezvousEnds) drop(mailbox string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.held, mailbox)
}

func (e *rendezvousEnds) at(mailbox string) *onionRendezvous {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.held[mailbox]
}

func (e *rendezvousEnds) currentGuard() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.guard
}

func (e *rendezvousEnds) awaitAck(request string) chan byte {
	answer := make(chan byte, 1)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.acks[request] = answer
	return answer
}

func (e *rendezvousEnds) forgetAck(request string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.acks, request)
}

func (e *rendezvousEnds) answer(request string, code byte) {
	e.mu.Lock()
	answer := e.acks[request]
	e.mu.Unlock()
	if answer != nil {
		select {
		case answer <- code:
		default:
		}
	}
}
