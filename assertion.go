package evvapartner

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"time"
)

// ── private_key_jwt ────────────────────────────────────────────────────────
//
// WHY NO JWT LIBRARY. The SDK only ever SIGNS one fixed shape — a compact JWS with alg RS256 or ES256 over six claims
// — and never parses or verifies a token. That is about forty lines of standard-library code: base64url, SHA-256,
// PKCS #1 v1.5 or ECDSA, and the JOSE r||s encoding of an ECDSA signature. A general JWT library would add a
// dependency (and its CVE stream) to every partner's build for a feature the SDK uses in one direction only. The
// signatures are verified in the tests against the public key with crypto/rsa and crypto/ecdsa directly.

// assertionAlgorithm picks the JWS algorithm for a key: RS256 for RSA ≥ 2048 bits, ES256 for ECDSA on P-256.
func assertionAlgorithm(key crypto.Signer) (string, error) {
	switch pub := key.Public().(type) {
	case *rsa.PublicKey:
		if pub.N.BitLen() < 2048 {
			return "", fmt.Errorf("evvapartner: RSA key is %d bits; private_key_jwt requires at least 2048", pub.N.BitLen())
		}
		return "RS256", nil
	case *ecdsa.PublicKey:
		if pub.Curve == nil || pub.Curve.Params().Name != elliptic.P256().Params().Name {
			return "", errors.New("evvapartner: ECDSA key must be on P-256 for ES256")
		}
		return "ES256", nil
	default:
		return "", fmt.Errorf("evvapartner: unsupported private key type %T (want RSA or ECDSA P-256)", pub)
	}
}

// assertionClaims are the claims of a client assertion. iss = sub = client_id; aud = the token endpoint URL.
type assertionClaims struct {
	Issuer   string `json:"iss"`
	Subject  string `json:"sub"`
	Audience string `json:"aud"`
	IssuedAt int64  `json:"iat"`
	Expiry   int64  `json:"exp"`
	JWTID    string `json:"jti"`
}

// signClientAssertion builds a compact JWS for private_key_jwt. A fresh random jti is minted on every call: the API
// accepts each assertion once, so a retried token request must carry a NEW assertion.
func signClientAssertion(key crypto.Signer, keyID, clientID, audience string, now time.Time, ttl time.Duration) (string, error) {
	alg, err := assertionAlgorithm(key)
	if err != nil {
		return "", err
	}
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	if ttl > MaxAssertionTTL*time.Second {
		ttl = MaxAssertionTTL * time.Second
	}
	header := map[string]string{"alg": alg, "typ": "JWT"}
	if keyID != "" {
		header["kid"] = keyID
	}
	claims := assertionClaims{
		Issuer:   clientID,
		Subject:  clientID,
		Audience: audience,
		IssuedAt: now.Unix(),
		Expiry:   now.Add(ttl).Unix(),
		JWTID:    newUUIDv4(),
	}
	headerJSON, err := json.Marshal(header)
	if err != nil {
		return "", err
	}
	claimsJSON, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(headerJSON) + "." + enc.EncodeToString(claimsJSON)
	digest := sha256.Sum256([]byte(signingInput))

	// crypto.Signer: *rsa.PrivateKey signs PKCS #1 v1.5 for a plain crypto.Hash option, *ecdsa.PrivateKey returns
	// ASN.1 DER — and so do KMS/HSM signers, which is why the generic interface is used rather than the concrete keys.
	sig, err := key.Sign(rand.Reader, digest[:], crypto.SHA256)
	if err != nil {
		return "", fmt.Errorf("evvapartner: signing client assertion: %w", err)
	}
	if alg == "ES256" {
		sig, err = ecdsaDERToJOSE(sig, 32)
		if err != nil {
			return "", err
		}
	}
	return signingInput + "." + enc.EncodeToString(sig), nil
}

// ecdsaDERToJOSE converts an ASN.1 DER ECDSA signature to the fixed-width r||s form JWS requires.
func ecdsaDERToJOSE(der []byte, size int) ([]byte, error) {
	var parsed struct{ R, S *big.Int }
	rest, err := asn1.Unmarshal(der, &parsed)
	if err != nil || len(rest) != 0 || parsed.R == nil || parsed.S == nil {
		return nil, errors.New("evvapartner: signer returned a malformed ECDSA signature")
	}
	if parsed.R.Sign() <= 0 || parsed.S.Sign() <= 0 || parsed.R.BitLen() > size*8 || parsed.S.BitLen() > size*8 {
		return nil, errors.New("evvapartner: signer returned an out-of-range ECDSA signature")
	}
	out := make([]byte, 2*size)
	parsed.R.FillBytes(out[:size])
	parsed.S.FillBytes(out[size:])
	return out, nil
}

// ParsePrivateKeyPEM parses the first private key in PEM data: PKCS #8 ("PRIVATE KEY"), PKCS #1 ("RSA PRIVATE KEY")
// or SEC 1 ("EC PRIVATE KEY"). Encrypted PEM is refused — decrypt it with your secret manager first. The key must
// be usable for private_key_jwt (RSA ≥ 2048 bits or ECDSA P-256).
func ParsePrivateKeyPEM(data []byte) (crypto.Signer, error) {
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			return nil, errors.New("evvapartner: no private key found in PEM data")
		}
		var (
			key any
			err error
		)
		switch block.Type {
		case "PRIVATE KEY":
			key, err = x509.ParsePKCS8PrivateKey(block.Bytes)
		case "RSA PRIVATE KEY":
			key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
		case "EC PRIVATE KEY":
			key, err = x509.ParseECPrivateKey(block.Bytes)
		case "ENCRYPTED PRIVATE KEY":
			return nil, errors.New("evvapartner: encrypted PEM private keys are not supported; decrypt the key first")
		default:
			continue // e.g. "EC PARAMETERS" preceding the key, or a certificate
		}
		if err != nil {
			return nil, fmt.Errorf("evvapartner: parsing %s: %w", block.Type, err)
		}
		signer, ok := key.(crypto.Signer)
		if !ok {
			return nil, fmt.Errorf("evvapartner: %T is not a signing key", key)
		}
		if _, err := assertionAlgorithm(signer); err != nil {
			return nil, err
		}
		return signer, nil
	}
}
