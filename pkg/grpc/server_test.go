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
	auth_pb "github.com/buildbarn/bb-storage/pkg/proto/auth"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	tls_configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
)

// ephemeralServerKeyPair creates a self-signed ECDSA P-256 key pair
// for "localhost" that is valid for the duration of a test run.
func ephemeralServerKeyPair(t *testing.T) (string, string) {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(privateKey)
	require.NoError(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
}

// handshakeWithServer dials the UNIX socket on which a gRPC server is
// listening and performs a TLS handshake using the provided client
// configuration.
func handshakeWithServer(t *testing.T, socketPath string, clientConfig *tls.Config) (tls.ConnectionState, error) {
	t.Helper()
	conn, err := net.Dial("unix", socketPath)
	require.NoError(t, err)
	defer conn.Close()

	tlsConn := tls.Client(conn, clientConfig)
	require.NoError(t, tlsConn.SetDeadline(time.Now().Add(30*time.Second)))
	err = tlsConn.Handshake()
	return tlsConn.ConnectionState(), err
}

func TestNewServersFromConfigurationAndServeMinimumTLSVersion(t *testing.T) {
	certificate, privateKey := ephemeralServerKeyPair(t)
	socketPath := filepath.Join(t.TempDir(), "bb_storage_test.sock")

	// Configure a gRPC server that enforces TLS 1.3, the way Bonanza
	// does for its externally reachable services.
	serverConfiguration := &configuration.ServerConfiguration{
		ListenPaths: []string{socketPath},
		AuthenticationPolicy: &configuration.AuthenticationPolicy{
			Policy: &configuration.AuthenticationPolicy_Allow{
				Allow: &auth_pb.AuthenticationMetadata{},
			},
		},
		TransportSecurity: &configuration.ServerConfiguration_Tls{
			Tls: &tls_configuration.ServerConfiguration{
				ServerKeyPair: &tls_configuration.X509KeyPair{
					KeyPair: &tls_configuration.X509KeyPair_Inline_{
						Inline: &tls_configuration.X509KeyPair_Inline{
							Certificate: certificate,
							PrivateKey:  privateKey,
						},
					},
				},
				MinimumTlsVersion: tls_configuration.ServerConfiguration_TLS_VERSION_1_3,
			},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			return bb_grpc.NewServersFromConfigurationAndServe(
				[]*configuration.ServerConfiguration{serverConfiguration},
				func(grpc.ServiceRegistrar) {},
				siblingsGroup,
				/* grpcClientFactory = */ nil)
		})
	}()
	defer func() {
		cancel()
		require.NoError(t, <-runDone)
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(socketPath)
		return err == nil
	}, 30*time.Second, 10*time.Millisecond, "gRPC server did not create its listening socket")

	t.Run("TLS12ClientRefused", func(t *testing.T) {
		// A client that can only do TLS 1.2 must not be able to
		// complete a handshake with the server.
		_, err := handshakeWithServer(t, socketPath, &tls.Config{
			InsecureSkipVerify: true,
			MaxVersion:         tls.VersionTLS12,
			NextProtos:         []string{"h2"},
		})
		require.Error(t, err)
	})

	t.Run("TLS13ClientAccepted", func(t *testing.T) {
		state, err := handshakeWithServer(t, socketPath, &tls.Config{
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS13,
			NextProtos:         []string{"h2"},
		})
		require.NoError(t, err)
		require.Equal(t, uint16(tls.VersionTLS13), state.Version)
		require.Equal(t, "h2", state.NegotiatedProtocol)
	})
}
