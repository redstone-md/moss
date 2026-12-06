package privacypass

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// rfcVector is RFC 9578 Appendix A.2, test vector 1, shared with the Mosh
// client and issuer tests so all three agree on one token.
type rfcVector struct {
	PKI            string `json:"pkI"`
	TokenChallenge string `json:"token_challenge"`
	Token          string `json:"token"`
}

func loadVector(t *testing.T) (key, challenge, token []byte) {
	t.Helper()
	raw, err := os.ReadFile("testdata/rfc9578-type2-vector.json")
	if err != nil {
		t.Fatal(err)
	}
	var vector rfcVector
	if err := json.Unmarshal(raw, &vector); err != nil {
		t.Fatal(err)
	}
	decode := func(text string) []byte {
		bytes, err := hex.DecodeString(text)
		if err != nil {
			t.Fatal(err)
		}
		return bytes
	}
	return decode(vector.PKI), decode(vector.TokenChallenge), decode(vector.Token)
}

func TestTheRFCVectorTokenVerifiesAndATamperedOneDoesNot(t *testing.T) {
	key, challenge, token := loadVector(t)
	issuer, err := NewIssuer(key, "issuer.example")
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	digest := sha256.Sum256(challenge)
	if _, err := issuer.verify(token, digest); err != nil {
		t.Fatalf("the RFC token does not verify: %v", err)
	}
	for _, at := range []int{0, 2, 40, 70, TokenSize - 1} {
		tampered := append([]byte(nil), token...)
		tampered[at] ^= 1
		if _, err := issuer.verify(tampered, digest); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("a token with byte %d flipped verifies", at)
		}
	}
	if _, err := issuer.Verify(token); !errors.Is(err, ErrInvalidToken) {
		t.Fatal("a token for another challenge verifies against the pinned one")
	}
}

// A token the Mosh client finalized verifies against the challenge a fast
// relay pins: both build it from the issuer name alone.
func TestATokenMoshCoreFinalizedVerifiesAtAFastRelay(t *testing.T) {
	raw, err := os.ReadFile("testdata/mosh-core-token.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		PKI        string `json:"pkI"`
		IssuerName string `json:"issuer_name"`
		Token      string `json:"token"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	key, _ := hex.DecodeString(fixture.PKI)
	token, _ := hex.DecodeString(fixture.Token)
	issuer, err := NewIssuer(key, fixture.IssuerName)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	if _, err := issuer.Verify(token); err != nil {
		t.Fatalf("mosh-core's token does not verify: %v", err)
	}
}

func TestAKeyThatIsNotAnRSASSAPSSKeyIsRefused(t *testing.T) {
	key, _, _ := loadVector(t)
	if _, err := NewIssuer(key[:len(key)-1], "issuer.example"); err == nil {
		t.Fatal("a truncated key was pinned")
	}
	if _, err := NewIssuer(key, ""); err == nil {
		t.Fatal("an issuer without a name was pinned")
	}
}

func TestASpentTokenStaysSpentAcrossARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spent")
	first, err := OpenSpentSet(path)
	if err != nil {
		t.Fatal(err)
	}
	nonce := [nonceSize]byte{7}
	if !first.Spend(nonce) {
		t.Fatal("a fresh nonce was refused")
	}
	if first.Spend(nonce) {
		t.Fatal("a nonce was spent twice")
	}
	_ = first.Close()
	restarted, err := OpenSpentSet(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	if restarted.Spend(nonce) {
		t.Fatal("a restart forgot a spent nonce")
	}
	if !restarted.Spend([nonceSize]byte{8}) {
		t.Fatal("a fresh nonce was refused after the restart")
	}
}

func TestASpentSetOpensPastAnAppendACrashCutShort(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spent")
	spent := [nonceSize]byte{7}
	torn := append(spent[:], 1, 2, 3)
	if err := os.WriteFile(path, torn, 0o600); err != nil {
		t.Fatal(err)
	}
	set, err := OpenSpentSet(path)
	if err != nil {
		t.Fatalf("a torn last append kept the set closed: %v", err)
	}
	if set.Spend(spent) {
		t.Fatal("the nonce saved before the tear was forgotten")
	}
	fresh := [nonceSize]byte{8}
	if !set.Spend(fresh) {
		t.Fatal("a fresh nonce was refused")
	}
	_ = set.Close()

	restarted, err := OpenSpentSet(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	if restarted.Spend(fresh) {
		t.Fatal("a nonce spent after the tear was forgotten on restart")
	}
}
