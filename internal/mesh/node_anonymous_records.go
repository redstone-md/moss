package mesh

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/overlay"
)

// A host record is the ordinary reachability hint, stored under a key only room
// members can derive, plus a signature by the room's host key. Old cores store
// and serve it opaquely; old decoders ignore the extra member.
const (
	hostRecordDomain = "moss-anonymous-host-v1"
	// hostRecordLifetime is how long a fresh signature stays valid. Records
	// are republished every overlayRepublishEvery, well inside it.
	hostRecordLifetime = 5 * time.Minute
	// Guests accept a signature a little past its expiry, for clock skew, and
	// refuse one that claims to live much longer than a host ever signs for,
	// which bounds how long a captured record can be replayed.
	hostRecordSkew      = 2 * time.Minute
	hostRecordMaxFuture = 15 * time.Minute
)

// hostSignature is the "host" member of a host record's hint.
type hostSignature struct {
	Expires int64  `json:"exp"`
	Sig     []byte `json:"sig"`
}

// anonymousLookupKey is where a room's host records live. It needs the room
// key from the link and is bound to the host key, so a new host key (an
// address reset) moves the records to a new key.
func anonymousLookupKey(roomKey []byte, hostPublic ed25519.PublicKey) overlay.NodeID {
	mac := hmac.New(sha256.New, roomKey)
	mac.Write([]byte("moss-anonymous-hosts|"))
	mac.Write(hostPublic)
	return overlay.ChannelKey(string(mac.Sum(nil)))
}

// hostRecordMessage is what the host key signs: the lookup key, the provider
// (the STORE sender, i.e. the host's throwaway id), the expiry and every
// attachment, so a record cannot be moved to another key, provider or core.
func hostRecordMessage(lookupKey overlay.NodeID, providerID string, expires int64, attachments []string) []byte {
	msg := append([]byte(hostRecordDomain), 0)
	msg = append(msg, lookupKey[:]...)
	msg = binary.BigEndian.AppendUint16(msg, uint16(len(providerID)))
	msg = append(msg, providerID...)
	msg = binary.BigEndian.AppendUint64(msg, uint64(expires))
	msg = binary.BigEndian.AppendUint16(msg, uint16(len(attachments)))
	for _, addr := range attachments {
		msg = binary.BigEndian.AppendUint16(msg, uint16(len(addr)))
		msg = append(msg, addr...)
	}
	return msg
}

func signHostRecord(key ed25519.PrivateKey, lookupKey overlay.NodeID, providerID string, attachments []string, now time.Time) reachabilityHint {
	expires := now.Add(hostRecordLifetime).Unix()
	return reachabilityHint{
		Attachments: attachments,
		Host: &hostSignature{
			Expires: expires,
			Sig:     ed25519.Sign(key, hostRecordMessage(lookupKey, providerID, expires, attachments)),
		},
	}
}

// verifyHostRecord accepts a record only if the host key signed it for this
// lookup key, this provider and these attachments, and it is fresh.
func verifyHostRecord(hostPublic ed25519.PublicKey, lookupKey overlay.NodeID, providerID string, hint reachabilityHint, now time.Time) bool {
	if hint.Host == nil || len(hint.Attachments) == 0 || len(hostPublic) != ed25519.PublicKeySize {
		return false
	}
	expires := time.Unix(hint.Host.Expires, 0)
	if expires.Before(now.Add(-hostRecordSkew)) || expires.After(now.Add(hostRecordMaxFuture)) {
		return false
	}
	return ed25519.Verify(hostPublic, hostRecordMessage(lookupKey, providerID, hint.Host.Expires, hint.Attachments), hint.Host.Sig)
}

// overlayRecord is one record a node keeps alive in the overlay.
type overlayRecord struct {
	key     overlay.NodeID
	payload []byte
}

// ownOverlayRecords lists what this node publishes, given where it can be
// reached. Both publishers use it: the active republish loop and waiting
// presence. An ordinary node publishes its identity record first, then one
// record per automatically discovered topic. A hidden host publishes only its
// signed host record; a hidden guest publishes nothing.
func (n *Node) ownOverlayRecords(hint reachabilityHint) []overlayRecord {
	if n.anon != nil {
		if n.anon.role != anonymousHost || len(hint.Attachments) == 0 {
			return nil
		}
		signed := signHostRecord(n.anon.hostKey, n.anon.lookupKey, n.localPeerID(), hint.Attachments, time.Now())
		return []overlayRecord{{key: n.anon.lookupKey, payload: encodeHint(signed)}}
	}
	self, ok := n.localOverlayID()
	if !ok {
		return nil
	}
	payload := encodeHint(hint)
	records := []overlayRecord{{key: self, payload: payload}}
	for _, topic := range n.pubsub.SnapshotLocal() {
		if n.topicDiscoveryAutomatic(topic) {
			records = append(records, overlayRecord{key: overlay.ChannelKey(topic), payload: payload})
		}
	}
	return records
}

// carrierAddrs lists the addresses of a hidden node's carriers, its direct
// sessions. Every one of them is a core it chose to dial (P4), so each is a
// valid attachment for guests.
func (n *Node) carrierAddrs() map[string]string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	addrs := make(map[string]string, len(n.peers))
	for id, peer := range n.peers {
		if peer == nil || peer.relayed || peer.session == nil {
			continue
		}
		if addr := n.knownPeers[id].addr; addr != "" {
			addrs[id] = addr
		}
	}
	return addrs
}

// carrierAttachments is carrierAddrs as a host record's sorted attachment list.
func (n *Node) carrierAttachments() []string {
	addrs := n.carrierAddrs()
	attachments := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		attachments = append(attachments, addr)
	}
	sort.Strings(attachments)
	return attachments
}

// storeAtCarriers stores records directly at a hidden node's carriers. They
// are the cores closest to the lookup key that guests query (seed order), so
// no routing is involved, and the node never asks anyone else.
func (n *Node) storeAtCarriers(records []overlayRecord) int {
	stored := 0
	for id := range n.carrierAddrs() {
		peer := n.peerByID(id)
		if peer == nil {
			continue
		}
		for _, record := range records {
			if n.sendEnvelope(peer, gossip.Envelope{
				Type: gossip.TypeOverlayStore, OverlayKey: append([]byte(nil), record.key[:]...), Payload: record.payload,
			}) {
				stored++
			}
		}
	}
	return stored
}
