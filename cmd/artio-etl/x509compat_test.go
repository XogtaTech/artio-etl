package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"bytes"
	"math/big"
	"testing"
	"time"
)

// A SQL Server's own certificate can carry a negative serial; the TLS
// handshake must still parse it.
func TestNegativeSerialCertificateParses(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(0x5a3c),
		Subject:      pkix.Name{CommonName: "SQL_Server_Fallback_Certificate"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	// Go will not issue a negative serial, so turn the issued one negative:
	// INTEGER 0x5a3c (02 02 5a 3c) becomes -0x5a3c (02 02 a5 c4). Parsing
	// does not check the signature, so the edit stands.
	pos, neg := []byte{0x02, 0x02, 0x5a, 0x3c}, []byte{0x02, 0x02, 0xa5, 0xc4}
	if bytes.Count(der, pos) != 1 {
		t.Fatal("the serial is not where it should be")
	}
	der = bytes.Replace(der, pos, neg, 1)
	cert, err := x509.ParseCertificate(der)
	if err == nil && cert.SerialNumber.Sign() >= 0 {
		t.Fatal("the edited serial is not negative")
	}
	if err != nil {
		t.Fatalf("a negative-serial certificate must parse: %v", err)
	}
}
