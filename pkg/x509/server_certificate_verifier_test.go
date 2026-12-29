package x509_test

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

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/jmespath"
	"github.com/buildbarn/bb-storage/pkg/program"
	jmespath_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/jmespath"
	tls_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	bb_x509 "github.com/buildbarn/bb-storage/pkg/x509"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func generateTestServerCertWithSANs(
	t *testing.T,
	commonName string,
	dnsNames []string,
	emailAddresses []string,
	rawURIs []string,
) ([]byte, *x509.Certificate, tls.Certificate) {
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
		SerialNumber:   big.NewInt(2),
		Subject:        pkix.Name{CommonName: commonName},
		NotBefore:      now.Add(-time.Hour),
		NotAfter:       now.Add(24 * time.Hour),
		KeyUsage:       x509.KeyUsageDigitalSignature,
		ExtKeyUsage:    []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:       dnsNames,
		EmailAddresses: emailAddresses,
		URIs:           uris,
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caCert, &serverKey.PublicKey, caKey)
	require.NoError(t, err)
	serverCert, err := x509.ParseCertificate(serverDER)
	require.NoError(t, err)
	serverPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
	serverKeyDER, err := x509.MarshalECPrivateKey(serverKey)
	require.NoError(t, err)
	serverKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: serverKeyDER})
	serverTLSCert, err := tls.X509KeyPair(serverPEM, serverKeyPEM)
	require.NoError(t, err)

	return caPEM, serverCert, serverTLSCert
}

func startRawTLSServer(t *testing.T, serverCert tls.Certificate) string {
	t.Helper()

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.(*tls.Conn).Handshake()
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func TestServerCertificateVerifier(t *testing.T) {
	_, spiffeCert, _ := generateTestServerCertWithSANs(
		t,
		"spiffe-server",
		nil,
		nil,
		[]string{"spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage"},
	)
	_, fullCert, _ := generateTestServerCertWithSANs(
		t,
		"full-server",
		[]string{"storage.example.com"},
		[]string{"ops@example.com"},
		[]string{"spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage"},
	)

	t.Run("RejectSkipHostnameWithoutValidator", func(t *testing.T) {
		_, err := bb_x509.NewServerCertificateVerifier(true, nil)
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.InvalidArgument, "Cannot skip hostname verification without specifying a validation JMESPath expression"),
			err,
		)
	})

	t.Run("NilValidatorAllowsCert", func(t *testing.T) {
		verifier, err := bb_x509.NewServerCertificateVerifier(false, nil)
		require.NoError(t, err)
		require.False(t, verifier.SkipHostnameVerification())
		require.NoError(t, verifier.VerifyServerCertificate(spiffeCert))
	})

	t.Run("NilLeafCertificate", func(t *testing.T) {
		verifier, err := bb_x509.NewServerCertificateVerifier(true, jmespath.MustCompile("`true`"))
		require.NoError(t, err)
		require.True(t, verifier.SkipHostnameVerification())
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.Unauthenticated, "Server provided no X.509 server certificate"),
			verifier.VerifyServerCertificate(nil),
		)
	})

	t.Run("SPIFFEURIValidation", func(t *testing.T) {
		matchingVerifier, err := bb_x509.NewServerCertificateVerifier(
			true,
			jmespath.MustCompile(`contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`),
		)
		require.NoError(t, err)
		require.NoError(t, matchingVerifier.VerifyServerCertificate(spiffeCert))

		nonMatchingVerifier, err := bb_x509.NewServerCertificateVerifier(
			true,
			jmespath.MustCompile(`contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/other')`),
		)
		require.NoError(t, err)
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.Unauthenticated, "Rejected X.509 server certificate claims"),
			nonMatchingVerifier.VerifyServerCertificate(spiffeCert),
		)
	})

	t.Run("AllSANFieldsExposed", func(t *testing.T) {
		verifier, err := bb_x509.NewServerCertificateVerifier(
			false,
			jmespath.MustCompile(`contains(dnsNames, 'storage.example.com') && contains(emailAddresses, 'ops@example.com') && contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`),
		)
		require.NoError(t, err)
		require.NoError(t, verifier.VerifyServerCertificate(fullCert))
	})

	t.Run("NonBooleanResultRejected", func(t *testing.T) {
		verifier, err := bb_x509.NewServerCertificateVerifier(
			true,
			jmespath.MustCompile(`uris[0]`),
		)
		require.NoError(t, err)
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.Unauthenticated, "Rejected X.509 server certificate claims"),
			verifier.VerifyServerCertificate(spiffeCert),
		)
	})
}

func TestServerCertificateVerifierFromConfiguration(t *testing.T) {
	t.Run("NilConfiguration", func(t *testing.T) {
		verifier, err := bb_x509.NewServerCertificateVerifierFromConfiguration(nil, nil)
		require.NoError(t, err)
		require.Nil(t, verifier)
	})

	t.Run("EmptyConfiguration", func(t *testing.T) {
		verifier, err := bb_x509.NewServerCertificateVerifierFromConfiguration(&tls_pb.ServerCertificateValidation{}, nil)
		require.NoError(t, err)
		require.Nil(t, verifier)
	})

	t.Run("SkipHostnameWithoutExpression", func(t *testing.T) {
		_, err := bb_x509.NewServerCertificateVerifierFromConfiguration(
			&tls_pb.ServerCertificateValidation{
				SkipHostnameVerification: true,
			},
			nil,
		)
		testutil.RequireEqualStatus(
			t,
			status.Error(codes.InvalidArgument, "Cannot skip hostname verification without specifying a validation JMESPath expression"),
			err,
		)
	})

	t.Run("EmptyExpressionString", func(t *testing.T) {
		_, err := bb_x509.NewServerCertificateVerifierFromConfiguration(
			&tls_pb.ServerCertificateValidation{
				SkipHostnameVerification:     true,
				ValidationJmespathExpression: &jmespath_pb.Expression{},
			},
			nil,
		)
		testutil.RequirePrefixedStatus(
			t,
			status.Error(codes.InvalidArgument, "Failed to compile validation JMESPath expression: "),
			err,
		)
	})

	t.Run("InvalidJMESPathSyntax", func(t *testing.T) {
		_, err := bb_x509.NewServerCertificateVerifierFromConfiguration(
			&tls_pb.ServerCertificateValidation{
				ValidationJmespathExpression: &jmespath_pb.Expression{
					Expression: "contains(uris, ",
				},
			},
			nil,
		)
		testutil.RequirePrefixedStatus(
			t,
			status.Error(codes.InvalidArgument, "Failed to compile validation JMESPath expression: "),
			err,
		)
	})

	t.Run("FailingTestVector", func(t *testing.T) {
		_, err := bb_x509.NewServerCertificateVerifierFromConfiguration(
			&tls_pb.ServerCertificateValidation{
				SkipHostnameVerification: true,
				ValidationJmespathExpression: &jmespath_pb.Expression{
					Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
					TestVectors: []*jmespath_pb.TestVector{
						{
							Input: &structpb.Struct{
								Fields: map[string]*structpb.Value{
									"uris": structpb.NewListValue(&structpb.ListValue{
										Values: []*structpb.Value{
											structpb.NewStringValue("spiffe://example.svc.id.goog/ns/buildbarn/sa/other"),
										},
									}),
								},
							},
							ExpectedOutput: structpb.NewBoolValue(true),
						},
					},
				},
			},
			nil,
		)
		testutil.RequirePrefixedStatus(
			t,
			status.Error(codes.InvalidArgument, "Failed to compile validation JMESPath expression: "),
			err,
		)
	})
}

func TestNewTLSConfigFromClientConfiguration(t *testing.T) {
	const expectedSPIFFE = "spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage"

	ca1PEM, _, spiffe1TLSCert := generateTestServerCertWithSANs(t, "spiffe1", nil, nil, []string{expectedSPIFFE})
	ca2PEM, _, spiffe2TLSCert := generateTestServerCertWithSANs(t, "spiffe2", nil, nil, []string{expectedSPIFFE})
	ca3PEM, _, dnsAndSpiffeCert := generateTestServerCertWithSANs(
		t,
		"dns-spiffe-ca3",
		[]string{"storage.example.com"},
		nil,
		[]string{expectedSPIFFE},
	)

	dial := func(addr string, cfg *tls.Config) error {
		conn, err := tls.Dial("tcp", addr, cfg)
		if err != nil {
			return err
		}
		return conn.Close()
	}

	t.Run("SPIFFEWithRotatingCA", func(t *testing.T) {
		srv1Addr := startRawTLSServer(t, spiffe1TLSCert)
		srv2Addr := startRawTLSServer(t, spiffe2TLSCert)

		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, ca1PEM, 0o600))

		ctrl := gomock.NewController(t)
		mockClock := mock.NewMockClock(ctrl)
		mockTicker := mock.NewMockTicker(ctrl)
		tickChan := make(chan time.Time)
		mockClock.EXPECT().NewTicker(util.CertPoolRefreshInterval).Return(mockTicker, tickChan)
		mockTicker.EXPECT().Stop()

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			tlsConfig, _, _, err := bb_x509.NewTLSConfigFromClientConfiguration(
				&tls_pb.ClientConfiguration{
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
				dependenciesGroup,
				mockClock,
			)
			require.NoError(t, err)
			require.True(t, tlsConfig.InsecureSkipVerify)

			// CA1 trusts srv1 and rejects srv2.
			require.NoError(t, dial(srv1Addr, tlsConfig))
			require.Error(t, dial(srv2Addr, tlsConfig))

			// Rotate CA file to CA2: srv2 succeeds and srv1 is rejected.
			require.NoError(t, os.WriteFile(caFile, ca2PEM, 0o600))
			tickChan <- time.Unix(1000, 0)
			tickChan <- time.Unix(1300, 0)
			require.NoError(t, dial(srv2Addr, tlsConfig))
			require.Error(t, dial(srv1Addr, tlsConfig))

			return nil
		})
		require.NoError(t, err)
	})

	t.Run("HostnameAndJMESPathBothEnforced", func(t *testing.T) {
		srvAddr := startRawTLSServer(t, dnsAndSpiffeCert)

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			// Matching hostname + matching SPIFFE URI succeeds.
			matchingCfg, _, _, err := bb_x509.NewTLSConfigFromClientConfiguration(
				&tls_pb.ClientConfiguration{
					ServerName: "storage.example.com",
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca3PEM),
						},
					},
					ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
						SkipHostnameVerification: false,
						ValidationJmespathExpression: &jmespath_pb.Expression{
							Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/bb-storage')`,
						},
					},
				},
				dependenciesGroup,
				clock.SystemClock,
			)
			require.NoError(t, err)
			require.False(t, matchingCfg.InsecureSkipVerify)
			require.NoError(t, dial(srvAddr, matchingCfg))

			// Wrong hostname + matching SPIFFE URI fails.
			wrongHostCfg := matchingCfg.Clone()
			wrongHostCfg.ServerName = "other.example.com"
			require.Error(t, dial(srvAddr, wrongHostCfg))

			// Matching hostname + non-matching SPIFFE URI fails.
			wrongURICfg, _, _, err := bb_x509.NewTLSConfigFromClientConfiguration(
				&tls_pb.ClientConfiguration{
					ServerName: "storage.example.com",
					ServerCertificateAuthorities: &tls_pb.X509CertificateAuthorities{
						CertificateAuthorities: &tls_pb.X509CertificateAuthorities_Inline{
							Inline: string(ca3PEM),
						},
					},
					ServerCertificateValidation: &tls_pb.ServerCertificateValidation{
						SkipHostnameVerification: false,
						ValidationJmespathExpression: &jmespath_pb.Expression{
							Expression: `contains(uris, 'spiffe://example.svc.id.goog/ns/buildbarn/sa/wrong')`,
						},
					},
				},
				dependenciesGroup,
				clock.SystemClock,
			)
			require.NoError(t, err)
			require.Error(t, dial(srvAddr, wrongURICfg))

			return nil
		})
		require.NoError(t, err)
	})
}
