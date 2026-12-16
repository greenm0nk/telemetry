package secretstest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// ClickHouseTLS returns the TLS settings a test's own client of the stack's
// ClickHouse dials it with, the sink's: it trusts the CA whose certificate f
// fetches, and no other.
func ClickHouseTLS(t testing.TB, f *secrets.Fetcher) *tls.Config {
	t.Helper()
	ca, err := f.Fetch(t.Context(), secrets.ClickHouseCA)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return TrustTLS(t, ca)
}

// TrustTLS returns the TLS settings of a client that trusts the CA whose
// certificate is ca, as PEM, and no other.
func TrustTLS(t testing.TB, ca string) *tls.Config {
	t.Helper()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(ca)) {
		t.Fatal("the CA's PEM holds no certificate that can be read")
	}
	return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
}

// CA is a test's own certificate authority, whose key never leaves the test:
// one a client under test trusts, or one it doesn't.
type CA struct {
	// PEM is the CA's certificate.
	PEM string
	// cert is that certificate, and key its key, which signs servers'.
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// NewCA returns a new CA, good for an hour.
func NewCA(t testing.TB) *CA {
	t.Helper()
	template := newTemplate("a test's CA")
	template.IsCA, template.KeyUsage = true, x509.KeyUsageCertSign
	key := newKey(t)
	cert := sign(t, template, template, key, key)
	return &CA{PEM: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})), cert: cert, key: key}
}

// ServerCertificate returns a server's certificate that ca signs, good until
// notAfter, for names, each a host name or an IP address, with its key.
func (ca *CA) ServerCertificate(t testing.TB, notAfter time.Time, names ...string) tls.Certificate {
	t.Helper()
	template := newTemplate("a test's server")
	template.NotAfter = notAfter
	template.KeyUsage, template.ExtKeyUsage = x509.KeyUsageDigitalSignature, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	for _, name := range names {
		if ip := net.ParseIP(name); ip != nil {
			template.IPAddresses = append(template.IPAddresses, ip)
			continue
		}
		template.DNSNames = append(template.DNSNames, name)
	}
	key := newKey(t)
	return tls.Certificate{Certificate: [][]byte{sign(t, template, ca.cert, key, ca.key).Raw}, PrivateKey: key}
}

// newTemplate returns a certificate's template for name, good from 2 hours
// ago, so one that has expired can have been good, for the next hour.
func newTemplate(name string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: time.Now().Add(time.Hour), BasicConstraintsValid: true,
	}
}

// newKey returns a new key on P-256, the curve make-certs.sh makes keys on.
func newKey(t testing.TB) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("make a key: %v", err)
	}
	return key
}

// sign returns template's certificate for key, signed by parent, whose key is
// parentKey.
func sign(t testing.TB, template, parent *x509.Certificate, key, parentKey *ecdsa.PrivateKey) *x509.Certificate {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, template, parent, key.Public(), parentKey)
	if err != nil {
		t.Fatalf("sign a certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse the certificate just signed: %v", err)
	}
	return cert
}
