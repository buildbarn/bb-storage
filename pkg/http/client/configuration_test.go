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
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	http_client "github.com/buildbarn/bb-storage/pkg/http/client"
	http_client_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
	jmespath_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/jmespath"
	tls_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

func generateTestHTTPServerCAAndCertWithSANs(t *testing.T, commonName string, dnsNames []string, ipAddresses []net.IP, rawURIs []string) ([]byte, tls.Certificate) {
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

	var uris []*url.URL
	for _, rawURI := range rawURIs {
		u, err := url.Parse(rawURI)
		require.NoError(t, err)
		uris = append(uris, u)
	}

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     dnsNames,
		IPAddresses:  ipAddresses,
		URIs:         uris,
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

func TestNewRoundTripperFromConfigurationServerCertificateValidation(t *testing.T) {
	const expectedSPIFFE = "spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage"

	spiffeCA1PEM, spiffeCert1 := generateTestHTTPServerCAAndCertWithSANs(t, "spiffe-http-1", nil, nil, []string{expectedSPIFFE})
	spiffeCA2PEM, spiffeCert2 := generateTestHTTPServerCAAndCertWithSANs(t, "spiffe-http-2", nil, nil, []string{expectedSPIFFE})
	dualCAPEM, dualCert := generateTestHTTPServerCAAndCertWithSANs(
		t,
		"dual-http",
		[]string{"http.example.com"},
		[]net.IP{net.ParseIP("127.0.0.1")},
		[]string{expectedSPIFFE},
	)

	getWithConfig := func(t *testing.T, url string, cfg *http_client_pb.Configuration) error {
		t.Helper()
		rt, err := http_client.NewRoundTripperFromConfiguration(cfg)
		require.NoError(t, err)
		httpClient := &http.Client{Transport: rt}
		resp, err := httpClient.Get(url)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		return nil
	}

	t.Run("RejectSkipHostnameWithoutExpression", func(t *testing.T) {
		_, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerCertificateAuthorities: string(spiffeCA1PEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: true,
				},
			},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to create server certificate verifier: Cannot skip hostname verification without specifying a validation JMESPath expression"), err)
	})

	t.Run("RejectInvalidJMESPathExpression", func(t *testing.T) {
		_, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerCertificateAuthorities: string(spiffeCA1PEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: true,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: "contains(uris, ",
					},
				},
			},
		})
		testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Failed to create server certificate verifier: Failed to compile validation JMESPath expression: "), err)
	})

	t.Run("SPIFFEOnlyServerCertHandshakes", func(t *testing.T) {
		srv1 := startHTTPSServer(t, spiffeCert1)
		srv2 := startHTTPSServer(t, spiffeCert2)

		// Matching SPIFFE URI + trusted CA succeeds.
		require.NoError(t, getWithConfig(t, srv1.URL, &http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerCertificateAuthorities: string(spiffeCA1PEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: true,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
					},
				},
			},
		}))

		// Non-matching SPIFFE URI fails.
		require.Error(t, getWithConfig(t, srv1.URL, &http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerCertificateAuthorities: string(spiffeCA1PEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: true,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/other')`,
					},
				},
			},
		}))

		// Untrusted CA fails even with skip_hostname_verification=true.
		require.Error(t, getWithConfig(t, srv2.URL, &http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerCertificateAuthorities: string(spiffeCA1PEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: true,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
					},
				},
			},
		}))

		// skip_hostname_verification=false fails against SPIFFE-only cert.
		require.Error(t, getWithConfig(t, srv1.URL, &http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerCertificateAuthorities: string(spiffeCA1PEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: false,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
					},
				},
			},
		}))
	})

	t.Run("HostnameAndJMESPathBothEnforced", func(t *testing.T) {
		srv := startHTTPSServer(t, dualCert)

		// Matching hostname + matching SPIFFE URI succeeds.
		require.NoError(t, getWithConfig(t, srv.URL, &http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerName:                   "http.example.com",
				ServerCertificateAuthorities: string(dualCAPEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: false,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
					},
				},
			},
		}))

		// Wrong hostname + matching SPIFFE URI fails.
		require.Error(t, getWithConfig(t, srv.URL, &http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerName:                   "wrong.example.com",
				ServerCertificateAuthorities: string(dualCAPEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: false,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
					},
				},
			},
		}))

		// Matching hostname + non-matching SPIFFE URI fails.
		require.Error(t, getWithConfig(t, srv.URL, &http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerName:                   "http.example.com",
				ServerCertificateAuthorities: string(dualCAPEM),
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: false,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/other')`,
					},
				},
			},
		}))
	})

	t.Run("SPIFFEWithRotatingCA", func(t *testing.T) {
		srv1 := startHTTPSServer(t, spiffeCert1)
		srv2 := startHTTPSServer(t, spiffeCert2)

		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, spiffeCA1PEM, 0o600))

		rt, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
			Tls: &tls_pb.ClientConfiguration{
				ServerCertificateAuthoritiesFiles: &tls_pb.CertificateAuthoritiesFiles{
					CertificatePaths: []string{caFile},
					RefreshInterval:  durationpb.New(20 * time.Millisecond),
				},
				ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
					SkipHostnameVerification: true,
					ValidationJmespathExpression: &jmespath_pb.Expression{
						Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
					},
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

		// Rotate CA file to CA2.
		require.NoError(t, os.WriteFile(caFile, spiffeCA2PEM, 0o600))
		require.Eventually(t, func() bool {
			rt.(*http.Transport).CloseIdleConnections()
			return get(srv2.URL) == nil
		}, 5*time.Second, 20*time.Millisecond)

		rt.(*http.Transport).CloseIdleConnections()
		require.Error(t, get(srv1.URL))
	})
}
