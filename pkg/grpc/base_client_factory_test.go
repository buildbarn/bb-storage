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
)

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

func checkGRPCHealth(t *testing.T, conn grpc.ClientConnInterface) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		return err
	}
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
	return nil
}

func TestBaseClientFactoryServerCAs(t *testing.T) {
	ca1PEM, server1Cert := generateTestServerCAAndCertWithSANs(t, "server1", []string{"grpc.example.com"}, []net.IP{net.ParseIP("127.0.0.1")}, nil)
	caWrongIPPEM, serverWrongIPCert := generateTestServerCAAndCertWithSANs(t, "server-wrong-ip", nil, []net.IP{net.ParseIP("127.0.0.2")}, nil)

	t.Run("UnsetServerCAOneof", func(t *testing.T) {
		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: "127.0.0.1:1234",
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{},
					},
				},
				dependenciesGroup,
			)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to create TLS configuration: Failed to configure server certificate authorities: No certificate authorities specified"), err)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("InlineServerCA", func(t *testing.T) {
		serverAddr := startHealthGRPCServer(t, server1Cert)
		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			conn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: serverAddr,
					Tls: &tls_pb.ClientConfiguration{
						ServerName: "grpc.example.com",
						ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
							CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
								Inline: string(ca1PEM),
							},
						},
					},
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer conn.(*grpc.ClientConn).Close()
			require.NoError(t, checkGRPCHealth(t, conn))
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("FileServerCA", func(t *testing.T) {
		serverAddr := startHealthGRPCServer(t, server1Cert)
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, ca1PEM, 0o600))

		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			conn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: serverAddr,
					Tls: &tls_pb.ClientConfiguration{
						ServerName: "grpc.example.com",
						ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
							CertificateAuthorities: &tls_pb.X509CertificateAuthorities_File{
								File: caFile,
							},
						},
					},
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer conn.(*grpc.ClientConn).Close()
			require.NoError(t, checkGRPCHealth(t, conn))
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("FileServerCARejectsWrongIPSAN", func(t *testing.T) {
		serverAddr := startHealthGRPCServer(t, serverWrongIPCert)
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, caWrongIPPEM, 0o600))

		factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			conn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: serverAddr,
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
							CertificateAuthorities: &tls_pb.X509CertificateAuthorities_File{
								File: caFile,
							},
						},
					},
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer conn.(*grpc.ClientConn).Close()
			require.Error(t, checkGRPCHealth(t, conn))
			return nil
		})
		require.NoError(t, err)
	})
}

func TestBaseClientFactoryServerCertificateValidation(t *testing.T) {
	const expectedSPIFFE = "spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage"
	const wrongSPIFFE = "spiffe://example.svc.id.goog/ns/buildbarn/sa/other"

	ca1PEM, spiffe1Cert := generateTestServerCAAndCertWithSANs(t, "spiffe1", nil, nil, []string{expectedSPIFFE})
	_, wrongURICert := generateTestServerCAAndCertWithSANs(t, "spiffe-wrong", nil, nil, []string{wrongSPIFFE})
	ca2PEM, dnsAndSpiffeCert := generateTestServerCAAndCertWithSANs(t, "dns-spiffe", []string{"grpc.example.com"}, []net.IP{net.ParseIP("127.0.0.1")}, []string{expectedSPIFFE})

	spiffe1Addr := startHealthGRPCServer(t, spiffe1Cert)
	wrongURIAddr := startHealthGRPCServer(t, wrongURICert)
	dnsAndSpiffeAddr := startHealthGRPCServer(t, dnsAndSpiffeCert)

	factory := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil)

	t.Run("RejectSkipHostnameWithoutExpression", func(t *testing.T) {
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: spiffe1Addr,
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
							SkipHostnameVerification: true,
						},
					},
				},
				dependenciesGroup,
			)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to create TLS configuration: Failed to create server certificate verifier: Cannot skip hostname verification without specifying a validation JMESPath expression"), err)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("SPIFFEOnlyServerCertWithFileCA", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, ca1PEM, 0o600))

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			// Default verification rejects SPIFFE-only cert (no DNS/IP SANs).
			defaultConn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: spiffe1Addr,
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
							CertificateAuthorities: &tls_pb.X509CertificateAuthorities_File{
								File: caFile,
							},
						},
					},
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer defaultConn.(*grpc.ClientConn).Close()
			require.Error(t, checkGRPCHealth(t, defaultConn))

			// Custom SPIFFE validation accepts matching SPIFFE cert.
			okConn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: spiffe1Addr,
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
							CertificateAuthorities: &tls_pb.X509CertificateAuthorities_File{
								File: caFile,
							},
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
			defer okConn.(*grpc.ClientConn).Close()
			require.NoError(t, checkGRPCHealth(t, okConn))

			// Custom SPIFFE validation rejects wrong URI/CA.
			badConn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: wrongURIAddr,
					Tls: &tls_pb.ClientConfiguration{
						ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
							CertificateAuthorities: &tls_pb.X509CertificateAuthorities_File{
								File: caFile,
							},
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
			defer badConn.(*grpc.ClientConn).Close()
			require.Error(t, checkGRPCHealth(t, badConn))

			return nil
		})
		require.NoError(t, err)
	})

	t.Run("HostnameAndJMESPathBothEnforced", func(t *testing.T) {
		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			okConn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: dnsAndSpiffeAddr,
					Tls: &tls_pb.ClientConfiguration{
						ServerName: "grpc.example.com",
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
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer okConn.(*grpc.ClientConn).Close()
			require.NoError(t, checkGRPCHealth(t, okConn))

			wrongHostConn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: dnsAndSpiffeAddr,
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
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer wrongHostConn.(*grpc.ClientConn).Close()
			require.Error(t, checkGRPCHealth(t, wrongHostConn))

			wrongURIConn, err := factory.NewClientFromConfiguration(
				&grpc_pb.ClientConfiguration{
					Address: dnsAndSpiffeAddr,
					Tls: &tls_pb.ClientConfiguration{
						ServerName: "grpc.example.com",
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
				},
				dependenciesGroup,
			)
			require.NoError(t, err)
			defer wrongURIConn.(*grpc.ClientConn).Close()
			require.Error(t, checkGRPCHealth(t, wrongURIConn))

			return nil
		})
		require.NoError(t, err)
	})
}
