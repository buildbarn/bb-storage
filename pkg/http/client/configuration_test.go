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
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	http_client "github.com/buildbarn/bb-storage/pkg/http/client"
	"github.com/buildbarn/bb-storage/pkg/program"
	http_client_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
	jmespath_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/jmespath"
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

func generateTestHTTPServerCAAndCertWithSANs(t *testing.T, commonName string, dnsNames []string, ipAddresses []net.IP, rawURIs []string) ([]byte, *x509.CertPool, tls.Certificate) {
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
	ca1PEM, _, cert1 := generateTestHTTPServerCAAndCertWithSANs(t, "http1", nil, []net.IP{net.ParseIP("127.0.0.1")}, nil)
	caWrongIPPEM, _, wrongIPCertSignedByTrusted := generateTestHTTPServerCAAndCertWithSANs(t, "http-wrong-ip-trusted", nil, []net.IP{net.ParseIP("127.0.0.2")}, nil)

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
	_, ca1Pool, cert1 := generateTestHTTPServerCAAndCertWithSANs(t, "http1", nil, []net.IP{net.ParseIP("127.0.0.1")}, nil)
	_, ca2Pool, cert2 := generateTestHTTPServerCAAndCertWithSANs(t, "http2", nil, []net.IP{net.ParseIP("127.0.0.1")}, nil)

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

	require.NoError(t, get(srv1.URL))
	require.Error(t, get(srv2.URL))

	provider.pool.Store(ca2Pool)
	require.NoError(t, get(srv2.URL))
	require.Error(t, get(srv1.URL))
}

func TestNewRoundTripperFromConfigurationServerCertificateValidation(t *testing.T) {
	const expectedSPIFFE = "spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage"
	const wrongSPIFFE = "spiffe://example.svc.id.goog/ns/buildbarn/sa/other"

	ca1PEM, _, spiffe1Cert := generateTestHTTPServerCAAndCertWithSANs(t, "spiffe1", nil, nil, []string{expectedSPIFFE})
	_, _, wrongURICert := generateTestHTTPServerCAAndCertWithSANs(t, "spiffe-wrong", nil, nil, []string{wrongSPIFFE})
	ca2PEM, _, dnsAndSpiffeCert := generateTestHTTPServerCAAndCertWithSANs(t, "dns-spiffe", []string{"storage.example.com"}, []net.IP{net.ParseIP("127.0.0.1")}, []string{expectedSPIFFE})

	spiffe1Srv := startHTTPSServer(t, spiffe1Cert)
	wrongURISrv := startHTTPSServer(t, wrongURICert)
	dnsAndSpiffeSrv := startHTTPSServer(t, dnsAndSpiffeCert)

	get := func(rt http.RoundTripper, targetURL string) error {
		resp, err := (&http.Client{Transport: rt}).Get(targetURL)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		return nil
	}

	t.Run("RejectSkipHostnameWithoutExpression", func(t *testing.T) {
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
						SkipHostnameVerification: true,
					},
				},
			}, dependenciesGroup)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to create server certificate verifier: Cannot skip hostname verification without specifying a validation JMESPath expression"), err)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("SPIFFEOnlyServerCertHandshakes", func(t *testing.T) {
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			// Default verification fails on a SPIFFE-only cert with no DNS/IP SANs.
			defaultRT, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca1PEM),
						},
					},
				},
			}, dependenciesGroup)
			require.NoError(t, err)
			require.Error(t, get(defaultRT, spiffe1Srv.URL))

			// With skip_hostname_verification + SPIFFE URI expression, matching cert succeeds and wrong URI/CA fails.
			spiffeRT, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca1PEM),
						},
					},
					ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
						SkipHostnameVerification: true,
						ValidationJmespathExpression: &jmespath_pb.Expression{
							Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
						},
					},
				},
			}, dependenciesGroup)
			require.NoError(t, err)
			require.NoError(t, get(spiffeRT, spiffe1Srv.URL))
			require.Error(t, get(spiffeRT, wrongURISrv.URL))

			return nil
		})
		require.NoError(t, err)
	})

	t.Run("HostnameAndJMESPathBothEnforced", func(t *testing.T) {
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			strictRT, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerName: "storage.example.com",
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca2PEM),
						},
					},
					ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
						SkipHostnameVerification: false,
						ValidationJmespathExpression: &jmespath_pb.Expression{
							Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
						},
					},
				},
			}, dependenciesGroup)
			require.NoError(t, err)
			require.NoError(t, get(strictRT, dnsAndSpiffeSrv.URL))

			wrongHostRT, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerName: "other.example.com",
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca2PEM),
						},
					},
					ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
						SkipHostnameVerification: false,
						ValidationJmespathExpression: &jmespath_pb.Expression{
							Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
						},
					},
				},
			}, dependenciesGroup)
			require.NoError(t, err)
			require.Error(t, get(wrongHostRT, dnsAndSpiffeSrv.URL))

			wrongURIRT, err := http_client.NewRoundTripperFromConfiguration(&http_client_pb.Configuration{
				Tls: &tls_pb.ClientConfiguration{
					ServerName: "storage.example.com",
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca2PEM),
						},
					},
					ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
						SkipHostnameVerification: false,
						ValidationJmespathExpression: &jmespath_pb.Expression{
							Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/wrong')`,
						},
					},
				},
			}, dependenciesGroup)
			require.NoError(t, err)
			require.Error(t, get(wrongURIRT, dnsAndSpiffeSrv.URL))

			return nil
		})
		require.NoError(t, err)
	})
}
