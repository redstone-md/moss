package onion

import (
	"bytes"
	"testing"
)

func mustKey(t *testing.T, seed string) *Key {
	t.Helper()
	key, err := DeriveKey([]byte(seed))
	if err != nil {
		t.Fatalf("DeriveKey: %v", err)
	}
	return key
}

func TestPacketReachesExitThroughEveryLayer(t *testing.T) {
	relayA, relayB, exit := mustKey(t, "a"), mustKey(t, "b"), mustKey(t, "d")
	data := bytes.Repeat([]byte{0x5a}, 1200)
	packet, _, err := Seal([]Layer{
		{Key: relayA.Public(), Payload: []byte("to-b")},
		{Key: relayB.Public(), Payload: []byte("to-d")},
		{Key: exit.Public(), Payload: data},
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if len(packet) != PacketSize {
		t.Fatalf("packet is %d bytes, want the fixed %d", len(packet), PacketSize)
	}

	atA, err := relayA.Peel(packet)
	if err != nil || atA.Exit() || string(atA.Payload) != "to-b" {
		t.Fatalf("relay A peeled %q exit=%v err=%v", atA.Payload, atA.Exit(), err)
	}
	if len(atA.Next) != PacketSize || bytes.Equal(atA.Next, packet) {
		t.Fatal("relay A must forward a re-randomised packet of the same size")
	}
	atB, err := relayB.Peel(atA.Next)
	if err != nil || atB.Exit() || string(atB.Payload) != "to-d" {
		t.Fatalf("relay B peeled %q exit=%v err=%v", atB.Payload, atB.Exit(), err)
	}
	atExit, err := exit.Peel(atB.Next)
	if err != nil || !atExit.Exit() || !bytes.Equal(atExit.Payload, data) {
		t.Fatalf("exit peeled %d bytes exit=%v err=%v", len(atExit.Payload), atExit.Exit(), err)
	}
}

func TestWrongKeyCannotPeel(t *testing.T) {
	packet, _, err := Seal([]Layer{{Key: mustKey(t, "a").Public(), Payload: []byte("x")}})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := mustKey(t, "other").Peel(packet); err == nil {
		t.Fatal("a key outside the route peeled the packet")
	}
}

func TestReplayedPacketIsRefused(t *testing.T) {
	key := mustKey(t, "a")
	packet, _, err := Seal([]Layer{{Key: key.Public(), Payload: []byte("x")}})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := key.Peel(packet); err != nil {
		t.Fatalf("first Peel: %v", err)
	}
	if _, err := key.Peel(packet); err == nil {
		t.Fatal("the same packet was accepted twice")
	}
}

func TestReplyNamesTheLayerThatSentIt(t *testing.T) {
	relayA, relayB, exit := mustKey(t, "a"), mustKey(t, "b"), mustKey(t, "d")
	packet, circuit, err := Seal([]Layer{
		{Key: relayA.Public(), Payload: []byte("to-b")},
		{Key: relayB.Public(), Payload: []byte("to-d")},
		{Key: exit.Public(), Payload: []byte("data")},
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	atA, _ := relayA.Peel(packet)
	atB, _ := relayB.Peel(atA.Next)

	reply := atA.Return.Wrap(atB.Return.Originate([]byte("next hop down")))
	layer, msg, err := circuit.Open(reply)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if layer != 1 || string(msg) != "next hop down" {
		t.Fatalf("reply opened as layer %d %q, want layer 1 %q", layer, msg, "next hop down")
	}
}

func TestSealRefusesOversizedExitPayload(t *testing.T) {
	layers := []Layer{
		{Key: mustKey(t, "a").Public(), Payload: make([]byte, 32)},
		{Key: mustKey(t, "b").Public(), Payload: make([]byte, 32)},
		{Key: mustKey(t, "c").Public(), Payload: make([]byte, 32)},
		{Key: mustKey(t, "d").Public()},
	}
	limit := MaxExitPayload([]int{32, 32, 32})
	layers[3].Payload = make([]byte, limit)
	if _, _, err := Seal(layers); err != nil {
		t.Fatalf("a payload at the limit (%d bytes) was refused: %v", limit, err)
	}
	layers[3].Payload = make([]byte, limit+1)
	if _, _, err := Seal(layers); err == nil {
		t.Fatal("a payload one byte over the limit was sealed")
	}
}
