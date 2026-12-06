// Package privacypass redeems Privacy Pass tokens of the publicly
// verifiable type (RFC 9578, token type 0x0002: blind RSA, 2048-bit,
// RSASSA-PSS with SHA-384 and a 48-byte salt).
//
// A blind RSA signature is an ordinary RSASSA-PSS signature once the client
// unblinds it, so the standard library verifies it: this package owns the
// wire format and the replay memory, no cryptography of its own.
package privacypass

import (
	"bytes"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"errors"
)

// TokenType is the publicly verifiable blind RSA (2048-bit) token type.
const TokenType uint16 = 0x0002

// The token is token_type || nonce || challenge_digest || token_key_id ||
// authenticator; everything but the authenticator is what the issuer signs.
const (
	nonceSize        = 32
	digestSize       = 32
	keyIDSize        = 32
	authenticatorLen = 256
	inputSize        = 2 + nonceSize + digestSize + keyIDSize
	// TokenSize is the size of one encoded token.
	TokenSize = inputSize + authenticatorLen
)

// saltSize is the RSASSA-PSS salt length of token type 2.
const saltSize = 48

var (
	// ErrInvalidToken means the token is malformed, for another issuer or
	// challenge, or its signature does not verify.
	ErrInvalidToken = errors.New("privacy pass token is invalid")
	// ErrSpent means the token was redeemed here before.
	ErrSpent = errors.New("privacy pass token was already spent")
)

// idRSASSAPSS is the algorithm the RFC's Issuer Public Key encoding names.
var idRSASSAPSS = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 1, 10}

// Issuer is a pinned token issuer: its public key, the key id tokens carry
// (SHA-256 of the encoded key) and the digest of the one challenge accepted.
type Issuer struct {
	key       *rsa.PublicKey
	keyID     [keyIDSize]byte
	challenge [digestSize]byte
}

// NewIssuer pins the issuer whose public key is encoded as RFC 9578 §8.2.2
// describes (a SubjectPublicKeyInfo naming RSASSA-PSS) and whose tokens
// answer the challenge with issuerName, no redemption context and no origin.
func NewIssuer(encodedKey []byte, issuerName string) (*Issuer, error) {
	var info struct {
		Algorithm pkix.AlgorithmIdentifier
		PublicKey asn1.BitString
	}
	rest, err := asn1.Unmarshal(encodedKey, &info)
	if err != nil || len(rest) != 0 || !info.Algorithm.Algorithm.Equal(idRSASSAPSS) {
		return nil, errors.New("privacy pass issuer key is not an RSASSA-PSS public key")
	}
	key, err := x509.ParsePKCS1PublicKey(info.PublicKey.Bytes)
	if err != nil || key.Size() != authenticatorLen {
		return nil, errors.New("privacy pass issuer key is not a 2048-bit RSA key")
	}
	if issuerName == "" || len(issuerName) > 0xffff {
		return nil, errors.New("privacy pass issuer name is empty or too long")
	}
	return &Issuer{key: key, keyID: sha256.Sum256(encodedKey), challenge: ChallengeDigest(issuerName, nil, "")}, nil
}

// ChallengeDigest is SHA-256 of the TokenChallenge (RFC 9577 §2.1) for token
// type 2 with the given issuer name, redemption context and origin info.
func ChallengeDigest(issuerName string, redemptionContext []byte, originInfo string) [digestSize]byte {
	var challenge bytes.Buffer
	_ = binary.Write(&challenge, binary.BigEndian, TokenType)
	_ = binary.Write(&challenge, binary.BigEndian, uint16(len(issuerName)))
	challenge.WriteString(issuerName)
	challenge.WriteByte(byte(len(redemptionContext)))
	challenge.Write(redemptionContext)
	_ = binary.Write(&challenge, binary.BigEndian, uint16(len(originInfo)))
	challenge.WriteString(originInfo)
	return sha256.Sum256(challenge.Bytes())
}

// KeyID is SHA-256 of the issuer's encoded key: what its tokens carry, and
// what a fast relay advertises it redeems.
func (i *Issuer) KeyID() []byte {
	return i.keyID[:]
}

// TokenKeyID is the issuer key id token carries, or nil when it is no
// token of this type.
func TokenKeyID(token []byte) []byte {
	if len(token) != TokenSize || binary.BigEndian.Uint16(token) != TokenType {
		return nil
	}
	return token[2+nonceSize+digestSize : inputSize]
}

// Verify checks token against the pinned issuer and challenge and returns
// its nonce, which names it in a spent set.
func (i *Issuer) Verify(token []byte) ([nonceSize]byte, error) {
	return i.verify(token, i.challenge)
}

func (i *Issuer) verify(token []byte, challenge [digestSize]byte) ([nonceSize]byte, error) {
	var nonce [nonceSize]byte
	if len(token) != TokenSize || binary.BigEndian.Uint16(token) != TokenType {
		return nonce, ErrInvalidToken
	}
	copy(nonce[:], token[2:])
	digest := token[2+nonceSize : 2+nonceSize+digestSize]
	keyID := token[2+nonceSize+digestSize : inputSize]
	if !bytes.Equal(digest, challenge[:]) || !bytes.Equal(keyID, i.keyID[:]) {
		return nonce, ErrInvalidToken
	}
	hashed := sha512.Sum384(token[:inputSize])
	options := &rsa.PSSOptions{SaltLength: saltSize, Hash: crypto.SHA384}
	if rsa.VerifyPSS(i.key, crypto.SHA384, hashed[:], token[inputSize:], options) != nil {
		return nonce, ErrInvalidToken
	}
	return nonce, nil
}
