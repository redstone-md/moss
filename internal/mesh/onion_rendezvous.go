package mesh

import (
	"crypto/ed25519"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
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

// onionMailboxHop opens a relay layer that names a mailbox instead of a node.
const onionMailboxHop byte = 1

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
// holds both ends' sessions, and with DistinctOperators neither is any relay
// of the same operator.
type OnionRendezvousOptions struct {
	Avoid             string
	DistinctOperators bool
	// FastIssuer is the issuer key id of the tokens the caller holds: the
	// rendezvous then waits at a relay that advertises it redeems them,
	// drawn at random among those, so a paid route can end there. Without
	// it, fast relays get no preference.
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
	return address, n.noteOnionError(err)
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
		if time.Until(deadline) <= 0 || !n.tryDirectConnect(relay, time.Until(deadline)) {
			continue
		}
		rendezvous, err := newOnionRendezvous(relay)
		if err != nil {
			return "", err
		}
		if n.registerMailbox(rendezvous, time.Until(deadline)) {
			n.onion.keepRendezvous(rendezvous)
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
		n.onion.dropRendezvous(parsed.mailbox)
	}
}

// rendezvousRelays lists consenting relays to wait at, best first: the
// sticky guard, then connected relays, then the rest, each group shuffled.
// With fastIssuer, relays that advertise they redeem its tokens come first,
// shuffled among themselves; a relay's fast claim changes nothing else.
func (n *Node) rendezvousRelays(avoid *rendezvousAddress, distinct bool, fastIssuer []byte) []string {
	directory := n.onion.directory.snapshot()
	avoidOperator := ""
	if avoid != nil && distinct {
		avoidOperator = operatorIn(directory, avoid.relay)
	}
	guard := n.onion.currentGuard()
	var first, connected, others []string
	for id, advert := range directory {
		switch {
		case !advert.relay || id == n.localPeerID():
		case avoid != nil && (id == avoid.relay || (distinct && advert.operatorOf() == avoidOperator)):
		case id == guard:
			first = append(first, id)
		case n.directPeerConnected(id):
			connected = append(connected, id)
		default:
			others = append(others, id)
		}
	}
	shuffleIDs(connected)
	shuffleIDs(others)
	ordered := slices.Concat(first, connected, others)
	if fastIssuer == nil {
		return ordered
	}
	isFast := func(id string) bool { return directory[id].fastFor(fastIssuer) }
	fast := slices.DeleteFunc(slices.Clone(ordered), func(id string) bool { return !isFast(id) })
	shuffleIDs(fast)
	return slices.Concat(fast, slices.DeleteFunc(ordered, isFast))
}

func shuffleIDs(ids []string) {
	rand.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
}

// operatorIn names who runs id by its advert, or id itself when unknown.
func operatorIn(directory map[string]onionAdvert, id string) string {
	if advert, ok := directory[id]; ok {
		return advert.operatorOf()
	}
	return onionAdvert{peerID: id}.operatorOf()
}

// registerMailbox asks rendezvous's relay to hold its mailbox and waits for
// the answer.
func (n *Node) registerMailbox(rendezvous *onionRendezvous, timeout time.Duration) bool {
	relay, mailbox := rendezvous.address.relay, rendezvous.address.mailbox
	n.mu.RLock()
	peer := n.peers[relay]
	n.mu.RUnlock()
	if peer == nil {
		return false
	}
	request := newLegID()
	answer := n.onion.awaitMailboxAck(request)
	defer n.onion.forgetMailboxAck(request)
	env := gossip.Envelope{
		Type:             gossip.TypeOnionMailbox,
		RequestID:        request,
		AdvertisedPeerID: mailbox,
		Signature:        ed25519.Sign(rendezvous.signer, onionMailboxSigned(relay, mailbox)),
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
	if peer == nil || env.RequestID == "" || !isPeerID(env.AdvertisedPeerID) {
		return
	}
	public, _ := hex.DecodeString(env.AdvertisedPeerID)
	if !ed25519.Verify(public, onionMailboxSigned(n.localPeerID(), env.AdvertisedPeerID), env.Signature) {
		n.countInbound("__onion_mailbox_unproven__")
		return
	}
	code := onionMailboxRefused
	if n.onion.relayConfig().Enabled {
		n.onion.mailboxes.put(env.AdvertisedPeerID, &onionMailbox{owner: peer})
		code = onionMailboxAccepted
	}
	n.sendOrEnqueue(peer, gossip.Envelope{Type: gossip.TypeOnionMailboxAck, RequestID: env.RequestID, Payload: []byte{code}})
}

func (n *Node) handleOnionMailboxAck(env gossip.Envelope) {
	if len(env.Payload) == 1 {
		n.onion.answerMailbox(env.RequestID, env.Payload[0])
	}
}

// mailboxOwner returns the live session that registered mailbox, if any.
// An entry whose session has since been replaced is gone with it.
func (n *Node) mailboxOwner(mailbox string) *peerConn {
	entry, ok := n.onion.mailboxes.get(mailbox)
	if !ok {
		return nil
	}
	n.mu.RLock()
	current := n.peers[entry.owner.id]
	n.mu.RUnlock()
	if current != entry.owner {
		n.onion.mailboxes.take(mailbox, func(*onionMailbox) bool { return true })
		return nil
	}
	return current
}
