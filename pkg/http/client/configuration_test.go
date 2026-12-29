package client_test

import (
	"context"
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
	"sync/atomic"
	"testing"
	"time"

	http_client "github.com/buildbarn/bb-storage/pkg/http/client"
	"github.com/buildbarn/bb-storage/pkg/program"
	http_client_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
	tls_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type atomicCertPoolProvider struct {
	pool atomic.Pointer[x509.CertPool]
}

func (p *atomicCertPoolProvider) GetCertPool() *x509.CertPool {
	return p.pool.Load()
}

func generateTestHTTPServerCAAndCertForIP(t *testing.T, commonName string, ip net.IP) ([]byte, *x509.CertPool, tls.Certificate) {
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
	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{ip},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCert, &serverKey.PublicKey, caKey)
	require.NoError(t, err)
	serverPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
	serverKeyDER, err := x509.MarshalECPrivateKey(serverKey)
	require.NoError(t, err)
	serverKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: serverKeyDER})
	serverTLSCert, err := tls.X509KeyPair(serverPEM, serverKeyPEM)
	require.NoError(t, err)

	return caPEM, caPool, serverTLSCert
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

func TestNewRoundTripperFromConfiguration(t *testing.T) {
	ca1PEM, _, cert1 := generateTestHTTPServerCAAndCertForIP(t, "http1", net.ParseIP("127.0.0.1"))
	caWrongIPPEM, _, wrongIPCertSignedByTrusted := generateTestHTTPServerCAAndCertForIP(t, "http-wrong-ip-trusted", net.ParseIP("127.0.0.2"))

	srv1 := startHTTPSServer(t, cert1)
	srvWrongIP := startHTTPSServer(t, wrongIPCertSignedByTrusted)

	t.Run("InlineServerCA", func(t *testing.T) {
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			rt, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca1PEM),
						},
					},
				},
			}, dependenciesGroup)
			require.NoError(t, err)

			resp, err := (&http.Client{Transport: rt}).Get(srv1.URL)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, http.StatusOK, resp.StatusCode)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("FileServerCAAndIPVerification", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, caWrongIPPEM, 0o600))

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			rt, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_File{
							File: caFile,
						},
					},
				},
			}, dependenciesGroup)
			require.NoError(t, err)

			// Connecting to 127.0.0.1 with a cert issued for 127.0.0.2 by a
			// trusted CA must fail standard library IP SAN verification.
			_, err = (&http.Client{Transport: rt}).Get(srvWrongIP.URL)
			require.Error(t, err)
			require.Contains(t, err.Error(), "certificate is valid for 127.0.0.2, not 127.0.0.1")
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("InvalidFileServerCA", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "bad.pem")
		require.NoError(t, os.WriteFile(caFile, []byte("invalid"), 0o600))

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_File{
							File: caFile,
						},
					},
				},
			}, dependenciesGroup)
			testutil.RequireEqualStatus(t, status.Errorf(codes.InvalidArgument, "Failed to configure server certificate authorities: Failed to initialize certificate authorities: Invalid certificate authority file %#v", caFile), err)
			return nil
		})
		require.NoError(t, err)
	})
}

func TestCertPoolUpdatingRoundTripperRotation(t *testing.T) {
	_, ca1Pool, cert1 := generateTestHTTPServerCAAndCertForIP(t, "http1", net.ParseIP("127.0.0.1"))
	_, ca2Pool, cert2 := generateTestHTTPServerCAAndCertForIP(t, "http2", net.ParseIP("127.0.0.1"))

	srv1 := startHTTPSServer(t, cert1)
	srv2 := startHTTPSServer(t, cert2)

	provider := &atomicCertPoolProvider{}
	provider.pool.Store(ca1Pool)

	rt := http_client.NewCertPoolUpdatingRoundTripper(&http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
	}, provider)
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

	// Rotate to CA2: srv2 succeeds and srv1 is rejected without caller calling CloseIdleConnections.
	provider.pool.Store(ca2Pool)
	require.NoError(t, get(srv2.URL))
	require.Error(t, get(srv1.URL))
}
