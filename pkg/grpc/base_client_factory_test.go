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
	"os"
	"path/filepath"
	"testing"
	"time"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	grpc_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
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

func generateTestServerCAAndCert(t *testing.T, commonName, dnsName string, ip net.IP) ([]byte, tls.Certificate) {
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
	}
	if dnsName != "" {
		serverTemplate.DNSNames = []string{dnsName}
	}
	if ip != nil {
		serverTemplate.IPAddresses = []net.IP{ip}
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

func TestBaseClientFactoryServerCAs(t *testing.T) {
	ca1PEM, server1Cert := generateTestServerCAAndCert(t, "server1", "grpc.example.com", net.ParseIP("127.0.0.1"))
	caWrongIPPEM, serverWrongIPCert := generateTestServerCAAndCert(t, "server-wrong-ip", "", net.ParseIP("127.0.0.2"))

	checkHealth := func(conn grpc.ClientConnInterface) error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		if err != nil {
			return err
		}
		require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
		return nil
	}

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
			require.NoError(t, checkHealth(conn))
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
			require.NoError(t, checkHealth(conn))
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
			require.Error(t, checkHealth(conn))
			return nil
		})
		require.NoError(t, err)
	})
}
