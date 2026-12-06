package mesh

import (
	"strings"
	"testing"
)

// signedAs is node's own advert re-signed under peerID, a spelling of
// node's id the caller picks.
func signedAs(node *Node, peerID string) onionAdvert {
	advert := node.onion.localAdvert()
	advert.peerID = peerID
	advert.signature = node.identity.Sign(onionAdvertPayload(advert.peerID, advert.key, advert.relay, advert.issued))
	return advert
}

func TestOnionAdvertRefusesAnotherSpellingOfItsPeerID(t *testing.T) {
	node := newOnionNet(t).start(onionNodeSpec{relay: true})
	id := onionID(node)
	if _, ok := onionAdvertFromEnvelope(signedAs(node, id).envelope()); !ok {
		t.Fatal("the advert under the node's own id was refused")
	}
	if _, ok := onionAdvertFromEnvelope(signedAs(node, strings.ToUpper(id)).envelope()); ok {
		t.Fatal("an advert under an uppercase spelling of the id was accepted")
	}
}
