package grpc_test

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
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	grpc_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	jmespath_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/jmespath"
	tls_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func generateTestServerCAAndCert(t *testing.T, commonName, dnsName string) ([]byte, tls.Certificate) {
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
		DNSNames:     []string{dnsName},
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

func startHealthGRPCServer(t *testing.T, serverCert tls.Certificate) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
	})))
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, healthServer)

	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = ln.Close()
	})
	return ln.Addr().String()
}

func TestBaseClientFactoryRotatingServerCAs(t *testing.T) {
	ca1PEM, server1Cert := generateTestServerCAAndCert(t, "server1", "grpc.example.com")
	ca2PEM, server2Cert := generateTestServerCAAndCert(t, "server2", "grpc.example.com")

	t.Run("ConflictingInlineAndFileServerCAs", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, ca1PEM, 0o600))

		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: "127.0.0.1:1234",
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: string(ca1PEM),
						ServerCertificateAuthoritiesFiles: &tls_pb.CertificateAuthoritiesFiles{
							CertificatePaths: []string{caFile},
							RefreshInterval:  durationpb.New(time.Minute),
						},
					},
				},
				dependenciesGroup,
			)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to create TLS configuration: Cannot specify both inline and file-based server certificate authorities"), err)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("LiveRotationAcrossHandshakes", func(t *testing.T) {
		server1Addr := startHealthGRPCServer(t, server1Cert)
		server2Addr := startHealthGRPCServer(t, server2Cert)

		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, ca1PEM, 0o600))

		var capturedDialOpts []grpc.DialOption
		capturingDialer := func(ctx context.Context, target string, opts ...grpc.DialOption) (grpc.ClientConnInterface, error) {
			capturedDialOpts = append([]grpc.DialOption(nil), opts...)
			return grpc.NewClient(target, opts...)
		}

		factory := bb_grpc.NewBaseClientFactory(capturingDialer, nil, nil, nil)

		checkHealth := func(addr string) error {
			conn, err := grpc.NewClient(addr, capturedDialOpts...)
			if err != nil {
				return err
			}
			defer conn.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
			if err != nil {
				return err
			}
			require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
			return nil
		}

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			conn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: server1Addr,
					Tls: &tls_pb.ClientConfiguration{
						ServerName: "grpc.example.com",
						ServerCertificateAuthoritiesFiles: &tls_pb.CertificateAuthoritiesFiles{
							CertificatePaths: []string{caFile},
							RefreshInterval:  durationpb.New(20 * time.Millisecond),
						},
					},
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer conn.(*grpc.ClientConn).Close()

			// Initial CA1 trusts server1 and rejects server2.
			require.NoError(t, checkHealth(server1Addr))
			require.Error(t, checkHealth(server2Addr))

			// Transient corrupt CA file retains CA1.
			require.NoError(t, os.WriteFile(caFile, []byte("corrupt"), 0o600))
			time.Sleep(60 * time.Millisecond)
			require.NoError(t, checkHealth(server1Addr))

			// Rotate CA file to CA2: server2 succeeds and server1 is rejected
			// using the exact same advancedtls credentials instance.
			require.NoError(t, os.WriteFile(caFile, ca2PEM, 0o600))
			require.Eventually(t, func() bool {
				return checkHealth(server2Addr) == nil
			}, 5*time.Second, 20*time.Millisecond)
			require.Error(t, checkHealth(server1Addr))

			return nil
		})
		require.NoError(t, err)
	})
}

func generateTestServerCAAndCertWithSANs(t *testing.T, commonName string, dnsNames []string, ipAddresses []net.IP, rawURIs []string) ([]byte, tls.Certificate) {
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

func TestBaseClientFactoryServerCertificateValidation(t *testing.T) {
	const expectedSPIFFE = "spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage"

	// SPIFFE-only server certs: URI SAN only, NO DNS or IP SANs.
	spiffeCA1PEM, spiffeServer1Cert := generateTestServerCAAndCertWithSANs(t, "spiffe-server-1", nil, nil, []string{expectedSPIFFE})
	spiffeCA2PEM, spiffeServer2Cert := generateTestServerCAAndCertWithSANs(t, "spiffe-server-2", nil, nil, []string{expectedSPIFFE})
	// Server cert with both DNS SAN and SPIFFE URI SAN.
	dualCAPEM, dualServerCert := generateTestServerCAAndCertWithSANs(
		t,
		"dual-server",
		[]string{"grpc.example.com"},
		[]net.IP{net.ParseIP("127.0.0.1")},
		[]string{expectedSPIFFE},
	)

	checkHealthWithConfig := func(t *testing.T, cfg *grpc_pb.ClientConfiguration) error {
		t.Helper()
		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		var callErr error
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			conn, err := factory.NewClientFromConfiguration(cfg, dependenciesGroup)
			if err != nil {
				callErr = err
				return nil
			}
			defer conn.(*grpc.ClientConn).Close()

			rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			resp, err := grpc_health_v1.NewHealthClient(conn).Check(rpcCtx, &grpc_health_v1.HealthCheckRequest{})
			if err != nil {
				callErr = err
				return nil
			}
			require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
			return nil
		})
		require.NoError(t, err)
		return callErr
	}

	t.Run("RejectSkipHostnameWithoutExpression", func(t *testing.T) {
		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: "127.0.0.1:1234",
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: string(spiffeCA1PEM),
						ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
							SkipHostnameVerification: true,
						},
					},
				},
				dependenciesGroup,
			)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to create server certificate verifier: Cannot skip hostname verification without specifying a validation JMESPath expression"), err)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("RejectInvalidJMESPathExpression", func(t *testing.T) {
		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: "127.0.0.1:1234",
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: string(spiffeCA1PEM),
						ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
							SkipHostnameVerification: true,
							ValidationJmespathExpression: &jmespath_pb.Expression{
								Expression: "contains(uris, ",
							},
						},
					},
				},
				dependenciesGroup,
			)
			testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Failed to create server certificate verifier: Failed to compile validation JMESPath expression: "), err)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("SPIFFEOnlyServerCertHandshakes", func(t *testing.T) {
		server1Addr := startHealthGRPCServer(t, spiffeServer1Cert)
		server2Addr := startHealthGRPCServer(t, spiffeServer2Cert)

		// Matching SPIFFE URI + trusted CA + skip_hostname_verification=true succeeds.
		require.NoError(t, checkHealthWithConfig(t, &grpc_pb.ClientConfiguration{
			Address: server1Addr,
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

		// Non-matching SPIFFE URI fails handshake.
		require.Error(t, checkHealthWithConfig(t, &grpc_pb.ClientConfiguration{
			Address: server1Addr,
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

		// Untrusted CA fails handshake even with skip_hostname_verification=true and matching SPIFFE URI.
		require.Error(t, checkHealthWithConfig(t, &grpc_pb.ClientConfiguration{
			Address: server2Addr,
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

		// skip_hostname_verification=false fails against SPIFFE-only cert (no DNS/IP SAN).
		require.Error(t, checkHealthWithConfig(t, &grpc_pb.ClientConfiguration{
			Address: server1Addr,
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
		dualAddr := startHealthGRPCServer(t, dualServerCert)

		// Matching hostname + matching SPIFFE URI succeeds.
		require.NoError(t, checkHealthWithConfig(t, &grpc_pb.ClientConfiguration{
			Address: dualAddr,
			Tls: &tls_pb.ClientConfiguration{
				ServerName:                   "grpc.example.com",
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
		require.Error(t, checkHealthWithConfig(t, &grpc_pb.ClientConfiguration{
			Address: dualAddr,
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
		require.Error(t, checkHealthWithConfig(t, &grpc_pb.ClientConfiguration{
			Address: dualAddr,
			Tls: &tls_pb.ClientConfiguration{
				ServerName:                   "grpc.example.com",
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
		server1Addr := startHealthGRPCServer(t, spiffeServer1Cert)
		server2Addr := startHealthGRPCServer(t, spiffeServer2Cert)

		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, spiffeCA1PEM, 0o600))

		var capturedDialOpts []grpc.DialOption
		capturingDialer := func(ctx context.Context, target string, opts ...grpc.DialOption) (grpc.ClientConnInterface, error) {
			capturedDialOpts = append([]grpc.DialOption(nil), opts...)
			return grpc.NewClient(target, opts...)
		}

		factory := bb_grpc.NewBaseClientFactory(capturingDialer, nil, nil, nil)

		checkHealth := func(addr string) error {
			conn, err := grpc.NewClient(addr, capturedDialOpts...)
			if err != nil {
				return err
			}
			defer conn.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
			if err != nil {
				return err
			}
			require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
			return nil
		}

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			conn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: server1Addr,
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
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer conn.(*grpc.ClientConn).Close()

			// CA1 trusts server1 and rejects server2.
			require.NoError(t, checkHealth(server1Addr))
			require.Error(t, checkHealth(server2Addr))

			// Rotate CA file to CA2: server2 succeeds and server1 is rejected.
			require.NoError(t, os.WriteFile(caFile, spiffeCA2PEM, 0o600))
			require.Eventually(t, func() bool {
				return checkHealth(server2Addr) == nil
			}, 5*time.Second, 20*time.Millisecond)
			require.Error(t, checkHealth(server1Addr))

			return nil
		})
		require.NoError(t, err)
	})
}
