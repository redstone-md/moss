package mesh

import (
	"encoding/hex"
	"fmt"
	"time"

	mcrypto "github.com/redstone-md/moss/internal/crypto"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/onion"
)

// Reply codes, sealed by the hop that originates a reply.
const (
	onionReplyDelivered byte = iota
	onionReplyUnreachable
	onionReplyRefused
	onionReplyOverLimit
	onionReplyTokenRefused
)

// onionDialTimeout bounds a relay's dial to a next hop it has no session with.
const onionDialTimeout = 3 * time.Second

// SetOnionRelay applies the owner's relay consent and budget at runtime
// and re-advertises the node, so senders learn the change. It refuses a
// config whose advert peers would drop, keeping the current one.
func (n *Node) SetOnionRelay(relay OnionRelayConfig) error {
	if err := relay.check(); err != nil {
		return n.noteOnionError(err)
	}
	n.onion.setRelay(relay)
	n.announceOnionAdvert()
	return nil
}

// check refuses what peers would not accept in the relay's advert: an
// operator name over onionOperatorLimit bytes.
func (r OnionRelayConfig) check() error {
	if len(r.Operator) > onionOperatorLimit {
		return fmt.Errorf("onion relay operator is %d bytes, at most %d", len(r.Operator), onionOperatorLimit)
	}
	return nil
}

// OnionRelay returns the owner's current relay consent and budget.
func (n *Node) OnionRelay() OnionRelayConfig {
	return n.onion.relayConfig()
}

// handleOnionPacket peels this node's layer off an inbound packet and either
// delivers it (this node is the target) or forwards it to the next hop. A
// packet this node cannot peel is dropped without a reply or a penalty: the
// previous hop only passed it on and cannot have checked it.
func (n *Node) handleOnionPacket(peer *peerConn, env gossip.Envelope) {
	if peer == nil || env.RequestID == "" || len(env.Payload) != onionWireSize {
		return
	}
	peeled, err := n.onion.key.Peel(env.Payload)
	if err != nil {
		n.countInbound("__onion_unpeelable__")
		return
	}
	if peeled.Exit() {
		n.tapOnion(peer.id, "", env, peeled)
		n.deliverOnionExit(peer, env.RequestID, n.localPeerID(), peeled)
		return
	}
	hop, ok := parseOnionHop(peeled.Payload)
	if !ok {
		return
	}
	var admitted bool
	if hop.fast {
		admitted = n.admitFastForward(peer, env.RequestID, hop, peeled)
	} else {
		admitted = n.admitOnionForward(peer, env.RequestID, peeled)
	}
	switch {
	case !admitted:
	case hop.mailbox:
		n.forwardToMailbox(peer, env, hex.EncodeToString(hop.next[:]), peeled)
	default:
		next := hex.EncodeToString(hop.next[:])
		n.tapOnion(peer.id, next, env, peeled)
		n.forwardOnion(peer, env.RequestID, next, peeled)
	}
}

// handleMailboxPacket opens a packet a relay passed down for one of this
// node's mailboxes. Only that mailbox's key opens it, and only as the exit
// of its route: the node's own key never touches mailbox traffic, so a
// packet sealed for the node and sent to a mailbox cannot tell anyone which
// node holds the mailbox.
func (n *Node) handleMailboxPacket(peer *peerConn, env gossip.Envelope) {
	if peer == nil || env.RequestID == "" || len(env.Payload) != onionWireSize {
		return
	}
	rendezvous := n.onion.rendezvousAt(env.AdvertisedPeerID)
	if rendezvous == nil || rendezvous.address.relay != peer.id {
		return
	}
	peeled, err := rendezvous.key.Peel(env.Payload)
	if err != nil || !peeled.Exit() {
		n.countInbound("__onion_mailbox_unpeelable__")
		return
	}
	n.tapOnion(peer.id, "", env, peeled)
	n.deliverOnionExit(peer, env.RequestID, rendezvous.address.mailbox, peeled)
}

func (n *Node) tapOnion(prev, next string, env gossip.Envelope, peeled onion.Peeled) {
	tap := n.onion.currentTap()
	if tap == nil {
		return
	}
	tap(onionTapEvent{prev: prev, next: next, env: env, peeled: append([]byte(nil), peeled.Payload...)})
}

// deliverOnionExit hands the payload to the packet callback under the
// sender id sealed inside it, and confirms a probe. target is who the
// packet was for: this node, or one of its mailboxes. A payload whose
// signature does not prove the sender id is dropped and counted.
func (n *Node) deliverOnionExit(peer *peerConn, leg, target string, peeled onion.Peeled) {
	exit := peeled.Payload
	if len(exit) < onionExitHeader {
		return
	}
	kind, sender, data := exit[0], exit[1:onionSenderEnd], exit[onionExitHeader:]
	signed := onionExitSigned(decodePeerID(target), kind, data)
	if !mcrypto.Verify(sender, signed, exit[onionSenderEnd:onionExitHeader]) {
		n.countInbound("__onion_sender_unproven__")
		return
	}
	switch kind {
	case onionKindProbe:
		n.replyOnion(peer, leg, peeled.Return, onionReplyDelivered)
	case onionKindData:
		packet := dispatchPacket{sender: [32]byte(sender), queueKey: decodePeerID(peer.id), data: append([]byte(nil), data...)}
		select {
		case n.dispatchCh <- packet:
		default:
			n.countInbound("__packet_dispatch_dropped__")
		}
	}
}

// admitOnionForward checks the owner's consent and budget for passing a
// peeled packet on, answering the previous hop when they refuse.
func (n *Node) admitOnionForward(prev *peerConn, prevLeg string, peeled onion.Peeled) bool {
	consented, withinLimit := n.onion.admitForward(len(peeled.Next))
	switch {
	case !consented:
		n.replyOnion(prev, prevLeg, peeled.Return, onionReplyRefused)
	case !withinLimit:
		n.replyOnion(prev, prevLeg, peeled.Return, onionReplyOverLimit)
	default:
		return true
	}
	return false
}

// forwardToMailbox passes an admitted packet down the session that
// registered mailbox. A mailbox is never dialled: without that session the
// packet is unreachable.
func (n *Node) forwardToMailbox(prev *peerConn, env gossip.Envelope, mailbox string, peeled onion.Peeled) {
	owner := n.mailboxOwner(mailbox)
	if owner == nil {
		n.replyOnion(prev, env.RequestID, peeled.Return, onionReplyUnreachable)
		return
	}
	n.tapOnion(prev.id, owner.id, env, peeled)
	leg := newLegID()
	n.onion.forwarded.put(leg, &onionForward{prev: prev.id, prevLeg: env.RequestID, next: owner.id, ret: peeled.Return})
	delivery := gossip.Envelope{Type: gossip.TypeOnionMailboxPacket, RequestID: leg, AdvertisedPeerID: mailbox, Payload: peeled.Next}
	if !n.sendOrEnqueue(owner, delivery) {
		n.replyOnion(prev, env.RequestID, peeled.Return, onionReplyUnreachable)
	}
}

// forwardOnion passes an admitted packet on and remembers the way back for
// the reply.
func (n *Node) forwardOnion(prev *peerConn, prevLeg, next string, peeled onion.Peeled) {
	if next == n.localPeerID() {
		n.replyOnion(prev, prevLeg, peeled.Return, onionReplyUnreachable)
		return
	}
	leg := newLegID()
	n.onion.forwarded.put(leg, &onionForward{prev: prev.id, prevLeg: prevLeg, next: next, ret: peeled.Return})
	env := gossip.Envelope{Type: gossip.TypeOnion, RequestID: leg, Payload: peeled.Next}
	n.mu.RLock()
	target := n.peers[next]
	n.mu.RUnlock()
	if target != nil {
		if !n.sendOrEnqueue(target, env) {
			n.replyOnion(prev, prevLeg, peeled.Return, onionReplyUnreachable)
		}
		n.preferOnionStreamLater(next)
		return
	}
	select {
	case n.onion.dials <- struct{}{}:
	default:
		n.replyOnion(prev, prevLeg, peeled.Return, onionReplyUnreachable)
		return
	}
	go n.dialAndForwardOnion(prev, prevLeg, next, env, peeled.Return)
}

// dialAndForwardOnion reaches a next hop this relay holds no session with.
// It holds one dial slot, released when it returns.
func (n *Node) dialAndForwardOnion(prev *peerConn, prevLeg, next string, env gossip.Envelope, ret *onion.Return) {
	defer func() { <-n.onion.dials }()
	if n.tryDirectConnect(next, onionDialTimeout) {
		n.mu.RLock()
		target := n.peers[next]
		n.mu.RUnlock()
		if target != nil && n.sendOrEnqueue(target, env) {
			return
		}
	}
	n.replyOnion(prev, prevLeg, ret, onionReplyUnreachable)
}

// preferOnionStream moves the session with peerID to a stream carrier when
// it rides datagrams: an onion envelope is about 3 KB, more than one
// datagram carries safely across paths that drop IP fragments. It blocks for
// at most timeout and retries a peer at most once a minute.
func (n *Node) preferOnionStream(peerID string, timeout time.Duration) {
	n.mu.RLock()
	peer := n.peers[peerID]
	n.mu.RUnlock()
	if peer != nil && !peer.relayed && timeout > 0 {
		n.preferRelayStream(peer, timeout)
	}
}

// preferOnionStreamLater runs preferOnionStream off the read loop, using a
// dial slot, when one is free.
func (n *Node) preferOnionStreamLater(peerID string) {
	n.mu.RLock()
	peer := n.peers[peerID]
	n.mu.RUnlock()
	if peer == nil || peer.relayed || peer.session == nil || isStreamNetwork(peer.session.RemoteAddr()) {
		return
	}
	select {
	case n.onion.dials <- struct{}{}:
		go func() {
			defer func() { <-n.onion.dials }()
			n.preferRelayStream(peer, n.config.HandshakeTimeout())
		}()
	default:
	}
}

func (n *Node) replyOnion(peer *peerConn, leg string, ret *onion.Return, code byte) {
	n.sendOrEnqueue(peer, gossip.Envelope{Type: gossip.TypeOnionReply, RequestID: leg, Payload: ret.Originate([]byte{code})})
}

// handleOnionReply routes a reply one link back: a relay re-wraps it for the
// previous hop, the sender opens it. A reply is accepted only from the peer
// the packet was sent to.
func (n *Node) handleOnionReply(peer *peerConn, env gossip.Envelope) {
	if peer == nil || env.RequestID == "" || len(env.Payload) != onion.ReplySize {
		return
	}
	fromNext := func(f *onionForward) bool { return f.next == peer.id }
	if forward, ok := n.onion.forwarded.take(env.RequestID, fromNext); ok {
		n.mu.RLock()
		prev := n.peers[forward.prev]
		n.mu.RUnlock()
		if prev != nil {
			n.sendOrEnqueue(prev, gossip.Envelope{Type: gossip.TypeOnionReply, RequestID: forward.prevLeg, Payload: forward.ret.Wrap(env.Payload)})
		}
		return
	}
	fromFirst := func(s *onionSent) bool { return s.route.relays[0] == peer.id }
	sent, ok := n.onion.sent.take(env.RequestID, fromFirst)
	if !ok {
		return
	}
	layer, msg, err := sent.circuit.Open(env.Payload)
	if err != nil || len(msg) != 1 {
		return
	}
	outcome := onionOutcome(layer, msg[0], len(sent.route.relays))
	if outcome != nil {
		n.failOnionRoute(sent.route, outcome)
	}
	if sent.done != nil {
		if outcome != nil {
			sent.done <- outcome
		} else {
			sent.done <- nil
		}
	}
}

// onionOutcome reads a reply from layer (0-based; relays first, then the
// target): nil for the target's confirmation, otherwise the failed hop.
func onionOutcome(layer int, code byte, relays int) *OnionHopError {
	switch code {
	case onionReplyDelivered:
		if layer == relays {
			return nil
		}
	case onionReplyUnreachable:
		return &OnionHopError{Hop: layer + 2, Relays: relays, Reason: OnionHopUnreachable}
	case onionReplyRefused:
		return &OnionHopError{Hop: layer + 1, Relays: relays, Reason: OnionRelayRefused}
	case onionReplyOverLimit:
		return &OnionHopError{Hop: layer + 1, Relays: relays, Reason: OnionRelayOverLimit}
	case onionReplyTokenRefused:
		return &OnionHopError{Hop: layer + 1, Relays: relays, Reason: OnionRelayTokenRefused}
	}
	return &OnionHopError{Hop: layer + 1, Relays: relays, Reason: OnionHopUnreachable}
}
