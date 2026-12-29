package util_test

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

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/program"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testPKI struct {
	caCert      *x509.Certificate
	caPEM       []byte
	leafCert    *x509.Certificate
	leafTLSCert tls.Certificate
}

func generateTestPKIWithTimes(t *testing.T, commonName, dnsName string, ip net.IP, serial int64, notBefore, notAfter time.Time) testPKI {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: commonName + " CA"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(serial + 1000),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if dnsName != "" {
		leafTemplate.DNSNames = []string{dnsName}
	}
	if ip != nil {
		leafTemplate.IPAddresses = []net.IP{ip}
	}

	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	require.NoError(t, err)
	leafCert, err := x509.ParseCertificate(leafDER)
	require.NoError(t, err)
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	require.NoError(t, err)
	leafKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})
	leafTLSCert, err := tls.X509KeyPair(leafPEM, leafKeyPEM)
	require.NoError(t, err)

	return testPKI{
		caCert:      caCert,
		caPEM:       caPEM,
		leafCert:    leafCert,
		leafTLSCert: leafTLSCert,
	}
}

func generateTestPKI(t *testing.T, commonName, dnsName string, ip net.IP) testPKI {
	t.Helper()
	now := time.Now()
	return generateTestPKIWithTimes(t, commonName, dnsName, ip, 1, now.Add(-time.Hour), now.Add(24*time.Hour))
}

func verifyLeafAgainstPool(pool *x509.CertPool, leaf *x509.Certificate, dnsName string) error {
	_, err := leaf.Verify(x509.VerifyOptions{
		DNSName: dnsName,
		Roots:   pool,
	})
	return err
}

func findGaugeMetric(t *testing.T, metricName, subject, serialNumber, usage string) (float64, bool) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != metricName {
			continue
		}
		for _, m := range family.GetMetric() {
			if matchMetricLabels(m.GetLabel(), subject, serialNumber, usage) {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func matchMetricLabels(labels []*dto.LabelPair, subject, serialNumber, usage string) bool {
	var gotSubject, gotSerial, gotUsage string
	for _, l := range labels {
		switch l.GetName() {
		case "subject":
			gotSubject = l.GetValue()
		case "serial_number":
			gotSerial = l.GetValue()
		case "certificate_usage":
			gotUsage = l.GetValue()
		}
	}
	return gotSubject == subject && gotSerial == serialNumber && gotUsage == usage
}

func TestCertPoolProviderFromConfiguration(t *testing.T) {
	pki1 := generateTestPKI(t, "ca1", "server.example.com", nil)
	pki2 := generateTestPKI(t, "ca2", "server.example.com", nil)

	t.Run("NilConfiguration", func(t *testing.T) {
		_, err := util.NewCertPoolProviderFromConfiguration(nil, "server", nil, nil)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No certificate authorities configuration provided"), err)
	})

	t.Run("UnsetOneof", func(t *testing.T) {
		_, err := util.NewCertPoolProviderFromConfiguration(&configuration.X509CertificateAuthorities{}, "server", nil, nil)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No certificate authorities specified"), err)
	})

	t.Run("InlineValid", func(t *testing.T) {
		provider, err := util.NewCertPoolProviderFromConfiguration(
			&configuration.X509CertificateAuthorities{
				CertificateAuthorities: &configuration.X509CertificateAuthorities_Inline{
					Inline: string(pki1.caPEM),
				},
			},
			"server",
			nil,
			nil,
		)
		require.NoError(t, err)
		require.NoError(t, verifyLeafAgainstPool(provider.GetCertPool(), pki1.leafCert, "server.example.com"))
		require.Error(t, verifyLeafAgainstPool(provider.GetCertPool(), pki2.leafCert, "server.example.com"))
	})

	t.Run("InlineInvalid", func(t *testing.T) {
		_, err := util.NewCertPoolProviderFromConfiguration(
			&configuration.X509CertificateAuthorities{
				CertificateAuthorities: &configuration.X509CertificateAuthorities_Inline{
					Inline: "not valid pem",
				},
			},
			"server",
			nil,
			nil,
		)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Invalid certificate authorities"), err)
	})

	t.Run("FileEmptyPath", func(t *testing.T) {
		_, err := util.NewCertPoolProviderFromConfiguration(
			&configuration.X509CertificateAuthorities{
				CertificateAuthorities: &configuration.X509CertificateAuthorities_File{
					File: "",
				},
			},
			"server",
			nil,
			nil,
		)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No certificate authority file path provided"), err)
	})

	t.Run("FileMissing", func(t *testing.T) {
		missingPath := filepath.Join(t.TempDir(), "missing-ca.pem")
		_, err := util.NewCertPoolProviderFromConfiguration(
			&configuration.X509CertificateAuthorities{
				CertificateAuthorities: &configuration.X509CertificateAuthorities_File{
					File: missingPath,
				},
			},
			"server",
			nil,
			nil,
		)
		testutil.RequirePrefixedStatus(t, status.Errorf(codes.InvalidArgument, "Failed to initialize certificate authorities: Failed to read certificate authority file %#v: ", missingPath), err)
	})

	t.Run("FileInvalidPEM", func(t *testing.T) {
		invalidPath := filepath.Join(t.TempDir(), "invalid-ca.pem")
		require.NoError(t, os.WriteFile(invalidPath, []byte("not valid pem"), 0o600))
		_, err := util.NewCertPoolProviderFromConfiguration(
			&configuration.X509CertificateAuthorities{
				CertificateAuthorities: &configuration.X509CertificateAuthorities_File{
					File: invalidPath,
				},
			},
			"server",
			nil,
			nil,
		)
		testutil.RequireEqualStatus(t, status.Errorf(codes.InvalidArgument, "Failed to initialize certificate authorities: Invalid certificate authority file %#v", invalidPath), err)
	})

	t.Run("FileConcatenatedBundle", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "bundle.pem")
		require.NoError(t, os.WriteFile(caFile, append(append([]byte(nil), pki1.caPEM...), pki2.caPEM...), 0o600))

		ctrl := gomock.NewController(t)
		mockClock := mock.NewMockClock(ctrl)
		mockTicker := mock.NewMockTicker(ctrl)
		tickChan := make(chan time.Time)
		mockClock.EXPECT().NewTicker(util.CertPoolRefreshInterval).Return(mockTicker, tickChan)
		mockTicker.EXPECT().Stop()

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			provider, err := util.NewCertPoolProviderFromConfiguration(
				&configuration.X509CertificateAuthorities{
					CertificateAuthorities: &configuration.X509CertificateAuthorities_File{
						File: caFile,
					},
				},
				"server",
				mockClock,
				func(r func(context.Context) error) {
					dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
						return r(ctx)
					})
				},
			)
			require.NoError(t, err)
			require.NoError(t, verifyLeafAgainstPool(provider.GetCertPool(), pki1.leafCert, "server.example.com"))
			require.NoError(t, verifyLeafAgainstPool(provider.GetCertPool(), pki2.leafCert, "server.example.com"))
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("FileRotationUnchangedCorruptAndMetricsCleanup", func(t *testing.T) {
		now := time.Now().Truncate(time.Second)
		mPKI1 := generateTestPKIWithTimes(t, "metric-ca1", "server.example.com", nil, 101, now.Add(-time.Hour), now.Add(24*time.Hour))
		mPKI2 := generateTestPKIWithTimes(t, "metric-ca2", "server.example.com", nil, 102, now.Add(-2*time.Hour), now.Add(48*time.Hour))
		usage := "server-rotation-test"

		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, mPKI1.caPEM, 0o600))

		ctrl := gomock.NewController(t)
		mockClock := mock.NewMockClock(ctrl)
		mockTicker := mock.NewMockTicker(ctrl)
		tickChan := make(chan time.Time)
		mockClock.EXPECT().NewTicker(util.CertPoolRefreshInterval).Return(mockTicker, tickChan)
		mockTicker.EXPECT().Stop()

		err := program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			provider, err := util.NewCertPoolProviderFromConfiguration(
				&configuration.X509CertificateAuthorities{
					CertificateAuthorities: &configuration.X509CertificateAuthorities_File{
						File: caFile,
					},
				},
				usage,
				mockClock,
				func(r func(context.Context) error) {
					dependenciesGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
						return r(ctx)
					})
				},
			)
			require.NoError(t, err)

			// Initial state trusts mPKI1 and records its expiry metrics.
			pool1 := provider.GetCertPool()
			require.NotNil(t, pool1)
			require.NoError(t, verifyLeafAgainstPool(pool1, mPKI1.leafCert, "server.example.com"))
			require.Error(t, verifyLeafAgainstPool(pool1, mPKI2.leafCert, "server.example.com"))

			notAfter1, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", mPKI1.caCert.Subject.String(), mPKI1.caCert.SerialNumber.Text(16), usage)
			require.True(t, ok)
			require.Equal(t, float64(mPKI1.caCert.NotAfter.UnixNano())/1e9, notAfter1)

			// Unchanged file skips rebuilding the pool (same pointer).
			tickChan <- now
			tickChan <- now.Add(util.CertPoolRefreshInterval)
			require.Same(t, pool1, provider.GetCertPool())

			// Corrupt file retains the previous valid pool and metrics.
			require.NoError(t, os.WriteFile(caFile, []byte("corrupt pem"), 0o600))
			tickChan <- now.Add(2 * util.CertPoolRefreshInterval)
			tickChan <- now.Add(3 * util.CertPoolRefreshInterval)
			require.Same(t, pool1, provider.GetCertPool())
			_, ok = findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", mPKI1.caCert.Subject.String(), mPKI1.caCert.SerialNumber.Text(16), usage)
			require.True(t, ok)

			// Missing file retains the previous valid pool.
			require.NoError(t, os.Remove(caFile))
			tickChan <- now.Add(4 * util.CertPoolRefreshInterval)
			tickChan <- now.Add(5 * util.CertPoolRefreshInterval)
			require.Same(t, pool1, provider.GetCertPool())

			// Rotate to mPKI2: pool updates, mPKI1 metrics are removed, mPKI2 metrics appear.
			require.NoError(t, os.WriteFile(caFile, mPKI2.caPEM, 0o600))
			tickChan <- now.Add(6 * util.CertPoolRefreshInterval)
			tickChan <- now.Add(7 * util.CertPoolRefreshInterval)

			pool2 := provider.GetCertPool()
			require.NotSame(t, pool1, pool2)
			require.NoError(t, verifyLeafAgainstPool(pool2, mPKI2.leafCert, "server.example.com"))
			require.Error(t, verifyLeafAgainstPool(pool2, mPKI1.leafCert, "server.example.com"))

			_, ok = findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", mPKI1.caCert.Subject.String(), mPKI1.caCert.SerialNumber.Text(16), usage)
			require.False(t, ok)
			_, ok = findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_before_time_seconds", mPKI1.caCert.Subject.String(), mPKI1.caCert.SerialNumber.Text(16), usage)
			require.False(t, ok)

			notAfter2, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", mPKI2.caCert.Subject.String(), mPKI2.caCert.SerialNumber.Text(16), usage)
			require.True(t, ok)
			require.Equal(t, float64(mPKI2.caCert.NotAfter.UnixNano())/1e9, notAfter2)

			return nil
		})
		require.NoError(t, err)
	})
}
