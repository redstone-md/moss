package gossip

type EnvelopeType string

const (
	TypeGraft                EnvelopeType = "graft"
	TypePrune                EnvelopeType = "prune"
	TypeIHave                EnvelopeType = "ihave"
	TypeIWant                EnvelopeType = "iwant"
	TypeIDontWant            EnvelopeType = "idontwant"
	TypePeerAnnounce         EnvelopeType = "peer_announce"
	TypeSupernodeAnnounce    EnvelopeType = "supernode_announce"
	TypeSupernodeRevoke      EnvelopeType = "supernode_revoke"
	TypeBindingRequest       EnvelopeType = "binding_request"
	TypeBindingResponse      EnvelopeType = "binding_response"
	TypeReachabilityRequest  EnvelopeType = "reachability_request"
	TypeReachabilityResponse EnvelopeType = "reachability_response"
	TypeHolePunchCoord       EnvelopeType = "hole_punch_coord"
	TypeRelayRequest         EnvelopeType = "relay_request"
	TypeRelayAccept          EnvelopeType = "relay_accept"
	TypeRelayData            EnvelopeType = "relay_data"
	TypeRelayClose           EnvelopeType = "relay_close"
	TypePublish              EnvelopeType = "publish"
	TypePing                 EnvelopeType = "ping"
	TypePong                 EnvelopeType = "pong"
	TypeStatDelta            EnvelopeType = "stat_delta"

	// TypeCarrierRetire is sent on a direct session its sender is about to
	// close after moving the peer to a relay. The receiver stops writing to
	// that session while the sender still drains it. Older nodes ignore the
	// type and observe the close as before.
	TypeCarrierRetire EnvelopeType = "carrier_retire"

	// TypeDirect carries raw directed data between two peers: one payload,
	// one recipient, no room. SendToPeer sends it down a direct Noise
	// session — already encrypted on the wire — so the payload rides the
	// envelope as-is, deliberately outside the room AEAD that seals
	// publishes. A relayed delivery never carries this type on the outer
	// wire: the relay path seals the same bytes inside a TypeRelayData
	// payload instead. Size-gated at Security.MaxMessageSizeBytes on both
	// the send and the receive side.
	TypeDirect EnvelopeType = "direct"

	// TypeRoomInvite carries a room-membership invitation: the creator of an
	// invitation-only room hands the invitee the room key, sealed to the
	// invitee's noise static so nobody else — the relaying substrate included
	// — can read it. The envelope is signed by the creator's Ed25519 key
	// (Signature) and names the invitee, who is the only node able to open
	// the payload. Sent peer-to-peer like TypeDirect, never flooded.
	TypeRoomInvite EnvelopeType = "room_invite"

	// TypeOnion carries one fixed-size Sphinx packet to the next hop of an
	// onion route (see internal/onion). It never names its sender: SenderID,
	// RelaySource and TraceHops stay empty, and RequestID is a fresh random
	// id per link, so no two links of a route share a value.
	TypeOnion EnvelopeType = "onion"
	// TypeOnionReply travels one link back along an onion route, answering
	// the TypeOnion with the same RequestID. Its payload is a reply sealed by
	// the hop that originated it and re-wrapped by every hop on the way back.
	TypeOnionReply EnvelopeType = "onion_reply"
	// TypeOnionAdvert carries one peer's onion key (AdvertisedOnionKey) and
	// its owner's relay consent (AdvertisedOnionRelay), the token issuer it
	// redeems as a fast relay (AdvertisedOnionFastIssuer) and operator
	// (AdvertisedOnionOperator), issued at Sequence (Unix nanoseconds) and
	// signed by AdvertisedPeerID in Signature. It is flooded like a peer
	// announcement but carries no address.
	TypeOnionAdvert EnvelopeType = "onion_advert"
	// TypeOnionMailbox asks a consenting relay to hold a rendezvous mailbox:
	// packets whose relay layer names the mailbox id (AdvertisedPeerID) go to
	// the session that registered it, and nowhere else. Signature is the
	// mailbox key's signature over the relay and the mailbox, so nobody can
	// claim a mailbox they hold no key for.
	TypeOnionMailbox EnvelopeType = "onion_mailbox"
	// TypeOnionMailboxAck answers a TypeOnionMailbox with the same RequestID;
	// Payload is one status byte.
	TypeOnionMailboxAck EnvelopeType = "onion_mailbox_ack"
	// TypeOnionMailboxPacket is a TypeOnion packet a relay passes down the
	// session that registered the mailbox AdvertisedPeerID. The receiver
	// opens it only with that mailbox's key, never with its node's.
	TypeOnionMailboxPacket EnvelopeType = "onion_mailbox_packet"

	// Overlay (Kademlia) lookup. Only publicly reachable nodes answer these —
	// a query cannot be delivered to a node nobody can dial — but any node,
	// NAT'd included, may ask, since outbound dials always work.
	TypeOverlayFindNode  EnvelopeType = "ov_find_node"
	TypeOverlayFindValue EnvelopeType = "ov_find_value"
	TypeOverlayNodes     EnvelopeType = "ov_nodes"
	TypeOverlayValues    EnvelopeType = "ov_values"
	TypeOverlayStore     EnvelopeType = "ov_store"
)

// OverlayContact is a routable core node returned by a lookup.
type OverlayContact struct {
	ID   []byte `json:"id"`
	Addr string `json:"addr"`
}

// OverlayProvider is one answer to a FIND_VALUE: peer P provides the key, and
// Payload carries the hint for reaching it (the core nodes it is attached to).
type OverlayProvider struct {
	Peer    []byte `json:"peer"`
	Payload []byte `json:"payload,omitempty"`
}

type Envelope struct {
	Type                   EnvelopeType `json:"type"`
	Channel                string       `json:"channel,omitempty"`
	MessageID              string       `json:"message_id,omitempty"`
	MessageIDs             []string     `json:"message_ids,omitempty"`
	Sequence               uint64       `json:"sequence,omitempty"`
	SenderID               []byte       `json:"sender_id,omitempty"`
	RelaySession           string       `json:"relay_session,omitempty"`
	RelaySource            string       `json:"relay_source,omitempty"`
	RelayTarget            string       `json:"relay_target,omitempty"`
	RelaySignature         []byte       `json:"relay_signature,omitempty"`
	RequestID              string       `json:"request_id,omitempty"`
	CoordStage             string       `json:"coord_stage,omitempty"`
	CoordAt                int64        `json:"coord_at,omitempty"`
	ObservedAddr           string       `json:"observed_addr,omitempty"`
	AdvertisedPeerID       string       `json:"advertised_peer_id,omitempty"`
	AdvertisedAddr         string       `json:"advertised_addr,omitempty"`
	AdvertisedNATType      string       `json:"advertised_nat_type,omitempty"`
	AdvertisedReachable    bool         `json:"advertised_reachable,omitempty"`
	AdvertisedRelayCapable bool         `json:"advertised_relay_capable,omitempty"`
	AdvertisedNoiseStatic  []byte       `json:"advertised_noise_static,omitempty"`
	AdvertisedSignature    []byte       `json:"advertised_signature,omitempty"`
	// AdvertisedOnionKey, AdvertisedOnionRelay, AdvertisedOnionFastIssuer
	// and AdvertisedOnionOperator are the payload of a TypeOnionAdvert.
	// AdvertisedOnionFastIssuer is the key id of the Privacy Pass issuer
	// whose tokens a fast relay takes, empty for any other relay, and
	// AdvertisedOnionFastCert the fast relay authority's certificate of it.
	AdvertisedOnionKey        []byte `json:"advertised_onion_key,omitempty"`
	AdvertisedOnionRelay      bool   `json:"advertised_onion_relay,omitempty"`
	AdvertisedOnionFastIssuer []byte `json:"advertised_onion_fast_issuer,omitempty"`
	AdvertisedOnionFastCert   []byte `json:"advertised_onion_fast_cert,omitempty"`
	AdvertisedOnionOperator   string `json:"advertised_onion_operator,omitempty"`
	Reachable                 bool   `json:"reachable,omitempty"`
	// Signature is the sender's Ed25519 signature over the envelope's
	// meaning: TypePublish signs the publish sender payload (see
	// publishSenderSignaturePayload), TypeRoomInvite signs the invite
	// payload. Additive and verify-on-present: a legacy sender never sets
	// it, a legacy receiver ignores it, and a present-but-invalid
	// signature is a drop, never a pass.
	Signature []byte `json:"signature,omitempty"`
	// TraceID is an optional end-to-end trace stamped by the publisher.
	// When set, each forwarder appends its peer ID to TraceHops (cap 16).
	// Without it — two nil checks, zero overhead, no extra bytes on the
	// wire. Additive and verify-free: old peers ignore unknown fields.
	TraceID   string   `json:"trace_id,omitempty"`
	TraceHops []string `json:"trace_hops,omitempty"`
	Payload   []byte   `json:"payload,omitempty"`

	// Overlay lookup fields.
	OverlayKey       []byte            `json:"ov_key,omitempty"`
	OverlayContacts  []OverlayContact  `json:"ov_contacts,omitempty"`
	OverlayProviders []OverlayProvider `json:"ov_providers,omitempty"`
}
