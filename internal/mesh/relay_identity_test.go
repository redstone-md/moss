package mesh

import (
	"fmt"
	"testing"
	"time"

	"github.com/redstone-md/moss/internal/gossip"
	"github.com/redstone-md/moss/internal/nat"
)

func TestRelayIdentityRefusesGraylistedRecipient(t *testing.T) {
	node, _, peer, claim := relayIdentityFixture(t)
	node.handlePeerAnnounce(peer, claim)
	recorded := newRecordedSession(t)
	recipient := &peerConn{id: "graylisted", session: recorded.session}
	node.scoring.SetApplicationScore(recipient.id, 2*gossip.GraylistThreshold)
	if node.introduceRelayEndpoint(recipient, peer.id) || recorded.writeCount() != 0 {
		t.Fatal("relay introduced an endpoint to a graylisted recipient")
	}
}

// Sessions sharing one public IP (a household, or one device running
// anonymous rooms next to its own identity) are introduced well past the
// gossip floor (-10); the colocation penalty does not withhold the claim.
func TestRelayIdentityIntroducesColocatedRecipient(t *testing.T) {
	for _, sessions := range []int{2, 4, 16} {
		t.Run(fmt.Sprint(sessions), func(t *testing.T) {
			node, _, peer, claim := relayIdentityFixture(t)
			node.handlePeerAnnounce(peer, claim)
			recorded := newRecordedSession(t)
			recipient := &peerConn{id: "colocated", session: recorded.session}
			node.scoring.ApplyIPColocationPenalty(recipient.id, sessions)
			if !node.introduceRelayEndpoint(recipient, peer.id) || recorded.writeCount() != 1 {
				t.Fatalf("relay withheld the endpoint claim from a recipient sharing an IP with %d sessions", sessions)
			}
		})
	}
}

func TestFullRelayDoesNotIntroduceRejectedSession(t *testing.T) {
	node, remote, peer, claim := relayIdentityFixture(t)
	node.handlePeerAnnounce(peer, claim)
	for i := range node.config.NAT.RelayMaxSessions {
		if !node.relaySessions.Acquire(fmt.Sprint(i)) {
			t.Fatal("capacity setup failed")
		}
	}
	recorded := newRecordedSession(t)
	node.peers["target"] = &peerConn{id: "target", session: recorded.session}
	node.handleRelayRequest(peer, remote.signRelayRequestEnvelope(gossip.Envelope{
		Type: gossip.TypeRelayRequest, RelaySession: "refused", RelaySource: peer.id, RelayTarget: "target",
	}))
	if recorded.writeCount() != 0 {
		t.Fatal("a capacity-refused relay request still introduced its source to the target")
	}
}

func relayIdentityFixture(t *testing.T) (*Node, *Node, *peerConn, gossip.Envelope) {
	t.Helper()
	node, remote, _ := peerExchangeFixture(t, 0)
	var remoteID, remoteKey [32]byte
	copy(remoteID[:], remote.identity.PublicKeyBytes())
	copy(remoteKey[:], remote.identity.NoiseStaticPublic())
	peer := &peerConn{id: remote.localPeerID(), session: newRecordedSessionForPeer(t, remoteID, remoteKey).session}
	node.peers[peer.id] = peer
	claim := remote.peerAnnouncementEnvelope(knownPeer{
		id: peer.id, addr: "203.0.113.10:45000", noiseStatic: remote.identity.NoiseStaticPublic(),
	})
	return node, remote, peer, claim
}

func TestFailedRelaySetupWritesLeaveNoSessionOrRoute(t *testing.T) {
	node, remote, peer, _ := relayIdentityFixture(t)
	node.peers["unwritable"] = &peerConn{id: "unwritable"}
	if _, err := node.OpenRelaySession("unwritable", remote.localPeerID(), time.Second); err == nil {
		t.Fatal("failed relay identity write reported success")
	}
	if len(node.relayLocals) != 0 {
		t.Fatal("failed outgoing setup retained its pending session")
	}
	node.handleRelayRequest(peer, remote.signRelayRequestEnvelope(gossip.Envelope{
		Type: gossip.TypeRelayRequest, RelaySession: "failed-forward", RelaySource: peer.id, RelayTarget: "unwritable",
	}))
	if len(node.relayRoutes) != 0 || node.relaySessions.Count() != 0 {
		t.Fatal("failed forwarding write retained relay capacity")
	}
}

func TestRelayIdentitySurvivesStatusAndOwnsClaim(t *testing.T) {
	node, remote, peer, claim := relayIdentityFixture(t)
	node.handlePeerAnnounce(peer, claim)
	node.handleEnvelope(peer, remote.signSupernodeEnvelope(gossip.Envelope{
		Type: gossip.TypeSupernodeAnnounce, AdvertisedPeerID: peer.id, AdvertisedAddr: claim.AdvertisedAddr,
		AdvertisedNATType: string(nat.TypePublic), AdvertisedReachable: true, AdvertisedRelayCapable: true,
	}))
	claim.AdvertisedSignature[0] ^= 1
	claim.AdvertisedNoiseStatic[0] ^= 1
	if peer.selfAnnouncement == nil || !verifyPeerAnnouncementEnvelope(*peer.selfAnnouncement) {
		t.Fatal("relay lost the original self-signed key claim or retained mutable caller slices")
	}
	recipient := newRecordedSession(t)
	if !node.introduceRelayEndpoint(&peerConn{session: recipient.session}, peer.id) || recipient.writeCount() != 1 {
		t.Fatal("relay could not backfill the authenticated endpoint claim")
	}
}

func TestRelayIdentityRejectsUnboundClaims(t *testing.T) {
	for _, kind := range []string{"signature", "key", "legacy", "third-party", "retired"} {
		t.Run(kind, func(t *testing.T) {
			node, remote, peer, claim := relayIdentityFixture(t)
			switch kind {
			case "signature":
				claim.AdvertisedSignature[0] ^= 1
			case "key":
				claim.AdvertisedNoiseStatic[0] ^= 1
				claim = remote.signPeerAnnouncementEnvelope(claim)
			case "legacy":
				claim.AdvertisedNoiseStatic = nil
				claim = remote.signPeerAnnouncementEnvelope(claim)
			case "third-party":
				peer.id = "forwarder"
			case "retired":
				node.peers[peer.id] = &peerConn{id: peer.id}
			}
			node.handlePeerAnnounce(peer, claim)
			if peer.selfAnnouncement != nil {
				t.Fatal("unbound or retired claim became a relay identity")
			}
		})
	}
}

func TestRelayAcceptBeforeIdentityCannotReportReady(t *testing.T) {
	node, remote, peer, claim := relayIdentityFixture(t)
	delete(node.peers, peer.id)
	peer = &peerConn{id: "relay", session: newRecordedSession(t).session}
	node.peers[peer.id] = peer
	accept := remote.signRelayAcceptEnvelope(gossip.Envelope{
		Type: gossip.TypeRelayAccept, RelaySession: "reordered", RelaySource: remote.localPeerID(), RelayTarget: node.localPeerID(),
	})
	wait := make(chan struct{})
	node.relayLocals[accept.RelaySession] = relayLocalSession{
		sessionID: accept.RelaySession, viaPeerID: peer.id, remotePeerID: remote.localPeerID(), wait: wait,
	}
	node.handleRelayAccept(peer, accept)
	select {
	case <-wait:
		t.Fatal("accept without a Noise key falsely reported relay readiness")
	default:
	}
	if _, exists := node.relayLocals[accept.RelaySession]; exists {
		t.Fatal("missing identity left a half-open relay session")
	}
	// An authenticated late claim enables a normal retry, never plaintext.
	node.handlePeerAnnounce(peer, claim)
	node.relayLocals[accept.RelaySession] = relayLocalSession{
		sessionID: accept.RelaySession, viaPeerID: peer.id, remotePeerID: remote.localPeerID(), wait: wait,
	}
	node.handleRelayAccept(peer, accept)
	select {
	case <-wait:
	default:
		t.Fatal("authenticated identity did not enable retry")
	}
	node.handleRelayClose(peer, gossip.Envelope{
		Type: gossip.TypeRelayClose, RelaySession: accept.RelaySession, RelayTarget: node.localPeerID(),
	})
	if node.peerByID(remote.localPeerID()) != nil {
		t.Fatal("closing a retried relay left an unusable peer in the routing table")
	}
}
