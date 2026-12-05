package mesh

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"time"
)

// A fast relay certificate is the authority's word that one relay redeems
// the tokens of one issuer key until a time: expires || signature, where
// expires is Unix seconds (8 bytes, big endian) and the Ed25519 signature
// covers fastCertLabel || relay id (32) || issuer key id (32) || expires.
//
// The authority key is not the token key: that one signs whatever blinded
// message a token holder sends it, so it would sign a certificate for
// anyone's relay.
const (
	fastCertLabel = "moss-fast-relay-cert/v1\x00"
	fastCertSize  = 8 + ed25519.SignatureSize
)

// parseFastAuthority reads Config.OnionFastAuthority: nil for none.
func parseFastAuthority(encoded string) (ed25519.PublicKey, error) {
	if encoded == "" {
		return nil, nil
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return nil, errors.New("onion fast authority is not a base64 Ed25519 public key")
	}
	return key, nil
}

// parseFastCertificate reads FastRelayConfig.Certificate: nil for none.
func parseFastCertificate(encoded string) ([]byte, error) {
	if encoded == "" {
		return nil, nil
	}
	cert, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(cert) != fastCertSize {
		return nil, errors.New("fast relay certificate is malformed")
	}
	return cert, nil
}

// fastCertifiedUntil is when authority's certificate in advert stops
// vouching that the relay redeems the issuer the advert names; zero when
// there is no authority or no valid certificate.
func fastCertifiedUntil(authority ed25519.PublicKey, advert onionAdvert) time.Time {
	if authority == nil || len(advert.fastIssuer) == 0 || len(advert.fastCert) != fastCertSize {
		return time.Time{}
	}
	relay := decodePeerID(advert.peerID)
	until := advert.fastCert[:8]
	signed := append(append(append([]byte(fastCertLabel), relay[:]...), advert.fastIssuer...), until...)
	if !ed25519.Verify(authority, signed, advert.fastCert[8:]) {
		return time.Time{}
	}
	return time.Unix(int64(binary.BigEndian.Uint64(until)), 0)
}
