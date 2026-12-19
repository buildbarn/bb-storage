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
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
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

func TestRotatingCertPool(t *testing.T) {
	pki1 := generateTestPKI(t, "ca1", "server.example.com", nil)
	pki2 := generateTestPKI(t, "ca2", "server.example.com", nil)

	t.Run("EmptyFileList", func(t *testing.T) {
		pool := util.NewRotatingCertPool(nil, "server")
		err := pool.LoadCertPool()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No certificate authority file paths provided"), err)
		require.Nil(t, pool.GetCertPool())
	})

	t.Run("MissingFile", func(t *testing.T) {
		missingPath := filepath.Join(t.TempDir(), "missing-ca.pem")
		pool := util.NewRotatingCertPool([]string{missingPath}, "server")
		err := pool.LoadCertPool()
		testutil.RequirePrefixedStatus(t, status.Errorf(codes.Unknown, "Failed to read certificate authority file %#v: ", missingPath), err)
		require.Nil(t, pool.GetCertPool())
	})

	t.Run("InvalidPEM", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "invalid-ca.pem")
		require.NoError(t, os.WriteFile(caFile, []byte("not a valid certificate"), 0o600))

		pool := util.NewRotatingCertPool([]string{caFile}, "server")
		err := pool.LoadCertPool()
		testutil.RequireEqualStatus(t, status.Errorf(codes.InvalidArgument, "Invalid certificate authority file %#v", caFile), err)
		require.Nil(t, pool.GetCertPool())
	})

	t.Run("LoadAndReloadUnchanged", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, pki1.caPEM, 0o600))

		pool := util.NewRotatingCertPool([]string{caFile}, "server")
		require.NoError(t, pool.LoadCertPool())

		firstPool := pool.GetCertPool()
		require.NotNil(t, firstPool)
		require.NoError(t, verifyLeafAgainstPool(firstPool, pki1.leafCert, "server.example.com"))
		require.Error(t, verifyLeafAgainstPool(firstPool, pki2.leafCert, "server.example.com"))

		// Reloading without changes should keep the exact same *x509.CertPool.
		require.NoError(t, pool.LoadCertPool())
		require.Same(t, firstPool, pool.GetCertPool())

		// Rewriting identical bytes should also keep the exact same *x509.CertPool.
		require.NoError(t, os.WriteFile(caFile, pki1.caPEM, 0o600))
		require.NoError(t, pool.LoadCertPool())
		require.Same(t, firstPool, pool.GetCertPool())
	})

	t.Run("MultiCertBundleAndMultipleFiles", func(t *testing.T) {
		tempDir := t.TempDir()

		// Concatenated bundle in a single file.
		bundleFile := filepath.Join(tempDir, "bundle.pem")
		bundlePEM := append(append([]byte(nil), pki1.caPEM...), pki2.caPEM...)
		require.NoError(t, os.WriteFile(bundleFile, bundlePEM, 0o600))

		bundlePool := util.NewRotatingCertPool([]string{bundleFile}, "server")
		require.NoError(t, bundlePool.LoadCertPool())
		require.NoError(t, verifyLeafAgainstPool(bundlePool.GetCertPool(), pki1.leafCert, "server.example.com"))
		require.NoError(t, verifyLeafAgainstPool(bundlePool.GetCertPool(), pki2.leafCert, "server.example.com"))

		// Multiple separate files.
		ca1File := filepath.Join(tempDir, "ca1.pem")
		ca2File := filepath.Join(tempDir, "ca2.pem")
		require.NoError(t, os.WriteFile(ca1File, pki1.caPEM, 0o600))
		require.NoError(t, os.WriteFile(ca2File, pki2.caPEM, 0o600))

		multiPool := util.NewRotatingCertPool([]string{ca1File, ca2File}, "server")
		require.NoError(t, multiPool.LoadCertPool())
		initialMultiPool := multiPool.GetCertPool()
		require.NoError(t, verifyLeafAgainstPool(initialMultiPool, pki1.leafCert, "server.example.com"))
		require.NoError(t, verifyLeafAgainstPool(initialMultiPool, pki2.leafCert, "server.example.com"))

		// If the second file becomes invalid during reload, keep the previous pool.
		require.NoError(t, os.WriteFile(ca2File, []byte("corrupt"), 0o600))
		err := multiPool.LoadCertPool()
		testutil.RequireEqualStatus(t, status.Errorf(codes.InvalidArgument, "Invalid certificate authority file %#v", ca2File), err)
		require.Same(t, initialMultiPool, multiPool.GetCertPool())
	})

	t.Run("LiveRotationAndRetainLastKnownGoodOnCorruptReload", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, pki1.caPEM, 0o600))

		pool := util.NewRotatingCertPool([]string{caFile}, "server")
		require.NoError(t, pool.LoadCertPool())
		pool1 := pool.GetCertPool()
		require.NoError(t, verifyLeafAgainstPool(pool1, pki1.leafCert, "server.example.com"))
		require.Error(t, verifyLeafAgainstPool(pool1, pki2.leafCert, "server.example.com"))

		// Corrupt file during reload should fail and preserve pool1.
		require.NoError(t, os.WriteFile(caFile, []byte("corrupt pem data"), 0o600))
		err := pool.LoadCertPool()
		testutil.RequireEqualStatus(t, status.Errorf(codes.InvalidArgument, "Invalid certificate authority file %#v", caFile), err)
		require.Same(t, pool1, pool.GetCertPool())
		require.NoError(t, verifyLeafAgainstPool(pool.GetCertPool(), pki1.leafCert, "server.example.com"))

		// Rotate to CA2: pool updates, CA2 leaf validates, CA1 leaf is rejected.
		require.NoError(t, os.WriteFile(caFile, pki2.caPEM, 0o600))
		require.NoError(t, pool.LoadCertPool())
		pool2 := pool.GetCertPool()
		require.NotSame(t, pool1, pool2)
		require.NoError(t, verifyLeafAgainstPool(pool2, pki2.leafCert, "server.example.com"))
		require.Error(t, verifyLeafAgainstPool(pool2, pki1.leafCert, "server.example.com"))
	})

	t.Run("RefreshOnInterval", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mockClock := mock.NewMockClock(ctrl)
		mockTicker := mock.NewMockTicker(ctrl)
		tickChan := make(chan time.Time)

		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, pki1.caPEM, 0o600))

		pool := util.NewRotatingCertPool([]string{caFile}, "test")
		require.NoError(t, pool.LoadCertPool())
		pool1 := pool.GetCertPool()

		mockClock.EXPECT().NewTicker(5*time.Minute).Return(mockTicker, tickChan)
		mockTicker.EXPECT().Stop()

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			pool.RefreshOnInterval(ctx, mockClock, 5*time.Minute)
		}()

		// Transient corrupt file on tick keeps last-known-good pool.
		// Sending a second tick on the unbuffered channel guarantees the
		// first LoadCertPool() has completed before we inspect or overwrite.
		require.NoError(t, os.WriteFile(caFile, []byte("corrupt"), 0o600))
		tickChan <- time.Unix(1000, 0)
		tickChan <- time.Unix(1300, 0)
		require.Same(t, pool1, pool.GetCertPool())

		require.NoError(t, os.WriteFile(caFile, pki2.caPEM, 0o600))
		tickChan <- time.Unix(1600, 0)

		require.Eventually(t, func() bool {
			return pool.GetCertPool() != pool1
		}, 5*time.Second, 5*time.Millisecond)
		require.NoError(t, verifyLeafAgainstPool(pool.GetCertPool(), pki2.leafCert, "server.example.com"))
		require.Error(t, verifyLeafAgainstPool(pool.GetCertPool(), pki1.leafCert, "server.example.com"))

		cancel()
		<-done
	})

	t.Run("PrometheusExpiryMetricsAndRotationCleanup", func(t *testing.T) {
		t1Start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		t1End := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		t2Start := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
		t2End := time.Date(2028, 6, 1, 0, 0, 0, 0, time.UTC)

		// Use the same CommonName with different serial numbers to verify
		// overlapping rollover CAs are distinguished and stale CAs are deleted.
		rolloverPKI1 := generateTestPKIWithTimes(t, "metrics-rollover", "server.example.com", nil, 0x101, t1Start, t1End)
		rolloverPKI2 := generateTestPKIWithTimes(t, "metrics-rollover", "server.example.com", nil, 0x202, t2Start, t2End)

		caFile := filepath.Join(t.TempDir(), "rollover-ca.pem")
		bundle := append(append([]byte(nil), rolloverPKI1.caPEM...), rolloverPKI2.caPEM...)
		require.NoError(t, os.WriteFile(caFile, bundle, 0o600))

		const usage = "metrics_test_rotating"
		pool := util.NewRotatingCertPool([]string{caFile}, usage)
		require.NoError(t, pool.LoadCertPool())

		subject := rolloverPKI1.caCert.Subject.String()

		// Both rollover CAs should be reported simultaneously.
		nb1, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_before_time_seconds", subject, "101", usage)
		require.True(t, ok)
		require.Equal(t, float64(t1Start.Unix()), nb1)
		na1, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", subject, "101", usage)
		require.True(t, ok)
		require.Equal(t, float64(t1End.Unix()), na1)

		nb2, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_before_time_seconds", subject, "202", usage)
		require.True(t, ok)
		require.Equal(t, float64(t2Start.Unix()), nb2)
		na2, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", subject, "202", usage)
		require.True(t, ok)
		require.Equal(t, float64(t2End.Unix()), na2)

		// Remove CA1 from the bundle: CA1 metrics must be deleted while CA2 remains.
		require.NoError(t, os.WriteFile(caFile, rolloverPKI2.caPEM, 0o600))
		require.NoError(t, pool.LoadCertPool())

		_, ok = findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_before_time_seconds", subject, "101", usage)
		require.False(t, ok)
		_, ok = findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", subject, "101", usage)
		require.False(t, ok)

		na2, ok = findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", subject, "202", usage)
		require.True(t, ok)
		require.Equal(t, float64(t2End.Unix()), na2)
	})
}

func TestNewCertPoolFromPEM(t *testing.T) {
	tStart := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	tEnd := time.Date(2029, 2, 1, 0, 0, 0, 0, time.UTC)
	pki := generateTestPKIWithTimes(t, "inline-ca", "server.example.com", nil, 0x303, tStart, tEnd)

	_, err := util.NewCertPoolFromPEM([]byte("invalid"), "metrics_test_inline")
	testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Invalid certificate authorities"), err)

	pool, err := util.NewCertPoolFromPEM(pki.caPEM, "metrics_test_inline")
	require.NoError(t, err)
	require.NotNil(t, pool)

	subject := pki.caCert.Subject.String()
	nb, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_before_time_seconds", subject, "303", "metrics_test_inline")
	require.True(t, ok)
	require.Equal(t, float64(tStart.Unix()), nb)
	na, ok := findGaugeMetric(t, "buildbarn_tls_ca_certificate_not_after_time_seconds", subject, "303", "metrics_test_inline")
	require.True(t, ok)
	require.Equal(t, float64(tEnd.Unix()), na)
}

func TestNewRotatingCertPoolFromConfiguration(t *testing.T) {
	pki := generateTestPKI(t, "ca", "server.example.com", nil)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caFile, pki.caPEM, 0o600))

	t.Run("NilConfiguration", func(t *testing.T) {
		_, _, err := util.NewRotatingCertPoolFromConfiguration(nil, "server")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No certificate authorities files configuration provided"), err)
	})

	t.Run("EmptyCertificatePaths", func(t *testing.T) {
		_, _, err := util.NewRotatingCertPoolFromConfiguration(&configuration.CertificateAuthoritiesFiles{
			RefreshInterval: durationpb.New(time.Minute),
		}, "server")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "No certificate authority file paths provided"), err)
	})

	t.Run("MissingRefreshInterval", func(t *testing.T) {
		_, _, err := util.NewRotatingCertPoolFromConfiguration(&configuration.CertificateAuthoritiesFiles{
			CertificatePaths: []string{caFile},
		}, "server")
		testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Failed to parse refresh interval: "), err)
	})

	t.Run("ZeroRefreshInterval", func(t *testing.T) {
		_, _, err := util.NewRotatingCertPoolFromConfiguration(&configuration.CertificateAuthoritiesFiles{
			CertificatePaths: []string{caFile},
			RefreshInterval:  durationpb.New(0),
		}, "server")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Refresh interval must be positive"), err)
	})

	t.Run("NegativeRefreshInterval", func(t *testing.T) {
		_, _, err := util.NewRotatingCertPoolFromConfiguration(&configuration.CertificateAuthoritiesFiles{
			CertificatePaths: []string{caFile},
			RefreshInterval:  durationpb.New(-time.Second),
		}, "server")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Refresh interval must be positive"), err)
	})

	t.Run("MissingFile", func(t *testing.T) {
		missingPath := filepath.Join(t.TempDir(), "missing.pem")
		_, _, err := util.NewRotatingCertPoolFromConfiguration(&configuration.CertificateAuthoritiesFiles{
			CertificatePaths: []string{missingPath},
			RefreshInterval:  durationpb.New(time.Minute),
		}, "server")
		testutil.RequirePrefixedStatus(t, status.Errorf(codes.InvalidArgument, "Failed to initialize certificate authorities: Failed to read certificate authority file %#v: ", missingPath), err)
	})

	t.Run("Valid", func(t *testing.T) {
		pool, interval, err := util.NewRotatingCertPoolFromConfiguration(&configuration.CertificateAuthoritiesFiles{
			CertificatePaths: []string{caFile},
			RefreshInterval:  durationpb.New(5 * time.Minute),
		}, "server")
		require.NoError(t, err)
		require.Equal(t, 5*time.Minute, interval)
		require.NoError(t, verifyLeafAgainstPool(pool.GetCertPool(), pki.leafCert, "server.example.com"))
	})
}
