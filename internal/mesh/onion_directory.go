package mesh

import (
	"encoding/hex"
	"strconv"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/onion"
)

// onionAdvert is what the directory knows about a peer's onion role: the key
// senders seal its layer for and whether its owner consented to relay. It
// rides peer announcements under its own signature (see
// gossip.Envelope.AdvertisedOnionSignature).
type onionAdvert struct {
	key       []byte
	relay     bool
	signature []byte
}

func onionAdvertPayload(peerID string, key []byte, relay bool) []byte {
	payload := make([]byte, 0, 128)
	payload = append(payload, "moss-onion-advert\x00"...)
	payload = append(payload, peerID...)
	payload = append(payload, 0)
	payload = append(payload, key...)
	payload = append(payload, 0)
	return strconv.AppendBool(payload, relay)
}

// onionAdvertFromEnvelope returns the advert an announcement carries when its
// signature checks out, and current otherwise: an announcement without one
// (from a node that predates onion routing, or a forger) changes nothing.
func onionAdvertFromEnvelope(current onionAdvert, env gossip.Envelope, check signatureCheck) onionAdvert {
	if !onion.ValidPublic(env.AdvertisedOnionKey) || len(env.AdvertisedOnionSignature) == 0 {
		return current
	}
	publicKey, err := hex.DecodeString(env.AdvertisedPeerID)
	if err != nil {
		return current
	}
	payload := onionAdvertPayload(env.AdvertisedPeerID, env.AdvertisedOnionKey, env.AdvertisedOnionRelay)
	if !check(publicKey, payload, env.AdvertisedOnionSignature) {
		return current
	}
	return onionAdvert{
		key:       append([]byte(nil), env.AdvertisedOnionKey...),
		relay:     env.AdvertisedOnionRelay,
		signature: append([]byte(nil), env.AdvertisedOnionSignature...),
	}
}

func (a onionAdvert) equal(b onionAdvert) bool {
	return a.relay == b.relay && equalBytes(a.key, b.key) && equalBytes(a.signature, b.signature)
}

// applyTo copies the advert onto an outgoing announcement.
func (a onionAdvert) applyTo(env *gossip.Envelope) {
	if len(a.key) == 0 {
		return
	}
	env.AdvertisedOnionKey = append([]byte(nil), a.key...)
	env.AdvertisedOnionRelay = a.relay
	env.AdvertisedOnionSignature = append([]byte(nil), a.signature...)
}

// localOnionAdvert signs this node's own advert. The relay flag follows the
// owner's current consent, so withdrawing it stops new routes at once.
func (n *Node) localOnionAdvert() onionAdvert {
	key := n.onion.key.Public()
	relay := n.onion.relayConfig().Enabled
	peerID := n.localPeerID()
	return onionAdvert{
		key:       key,
		relay:     relay,
		signature: n.identity.Sign(onionAdvertPayload(peerID, key, relay)),
	}
}

// onionDirectory snapshots the peers with a known onion key.
func (n *Node) onionDirectory() map[string]onionAdvert {
	n.mu.RLock()
	defer n.mu.RUnlock()
	entries := make(map[string]onionAdvert)
	for id, info := range n.knownPeers {
		if len(info.onion.key) != 0 {
			entries[id] = info.onion
		}
	}
	return entries
}
