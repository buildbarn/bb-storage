package client_test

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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	http_client "github.com/buildbarn/bb-storage/pkg/http/client"
	http_client_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
	tls_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/durationpb"
)

func generateTestHTTPServerCAAndCert(t *testing.T, commonName string) ([]byte, tls.Certificate) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName + " CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCert, &serverKey.PublicKey, caKey)
	require.NoError(t, err)
	serverPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
	serverKeyDER, err := x509.MarshalECPrivateKey(serverKey)
	require.NoError(t, err)
	serverKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: serverKeyDER})
	serverTLSCert, err := tls.X509KeyPair(serverPEM, serverKeyPEM)
	require.NoError(t, err)

	return caPEM, serverTLSCert
}

func startHTTPSServer(t *testing.T, cert tls.Certificate) *httptest.Server {
	t.Helper()

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func TestNewRoundTripperFromConfigurationRotatingServerCAs(t *testing.T) {
	ca1PEM, cert1 := generateTestHTTPServerCAAndCert(t, "http1")
	ca2PEM, cert2 := generateTestHTTPServerCAAndCert(t, "http2")

	srv1 := startHTTPSServer(t, cert1)
	srv2 := startHTTPSServer(t, cert2)

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caFile, ca1PEM, 0o600))

	rt, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
		Tls: &tls_pb.ClientConfiguration{
			ServerCertificateAuthoritiesFiles: &tls_pb.CertificateAuthoritiesFiles{
				CertificatePaths: []string{caFile},
				RefreshInterval:  durationpb.New(20 * time.Millisecond),
			},
		},
	})
	require.NoError(t, err)

	httpClient := &http.Client{Transport: rt}
	get := func(url string) error {
		resp, err := httpClient.Get(url)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		return nil
	}

	// Initial CA1 trusts srv1 and rejects srv2.
	require.NoError(t, get(srv1.URL))
	require.Error(t, get(srv2.URL))

	// Rotate CA file to CA2. Close idle connections so new TLS handshakes occur.
	require.NoError(t, os.WriteFile(caFile, ca2PEM, 0o600))
	require.Eventually(t, func() bool {
		rt.(*http.Transport).CloseIdleConnections()
		return get(srv2.URL) == nil
	}, 5*time.Second, 20*time.Millisecond)

	rt.(*http.Transport).CloseIdleConnections()
	require.Error(t, get(srv1.URL))
}
