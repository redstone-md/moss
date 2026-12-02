package moss

import "crypto/ed25519"

// HostAnonymousRoom listens in room under a throwaway identity that never
// touches the keystore. Guests find it only through records signed by
// hostKey and reach it over relays; no participant learns this node's id or
// address. The node must pin Config.AnonymousRoomCores. SubscribeRoom, PublishRoom and UnsubscribeRoom work on the room;
// LeaveRoom and Stop end it, and Start does not restore it. Calling again with
// the same room, PSK and key is a no-op.
//
// Anyone who subscribes a channel in the room receives what the host publishes
// there, so a reply channel must have a name only its requester knows.
func (n *Node) HostAnonymousRoom(room string, psk []byte, hostKey ed25519.PrivateKey) error {
	return errorCode(n.inner.HostAnonymousRoom(room, psk, hostKey))
}

// JoinAnonymousRoom joins room as a guest under a throwaway identity and talks
// only to hosts whose records verify under hostPublicKey. Publishes fail with
// "no peers" until a host is reached.
func (n *Node) JoinAnonymousRoom(room string, psk []byte, hostPublicKey ed25519.PublicKey) error {
	return errorCode(n.inner.JoinAnonymousRoom(room, psk, hostPublicKey))
}
