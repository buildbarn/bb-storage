package util

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	tlsCAPrometheusMetrics sync.Once

	tlsCACertificateNotBeforeTimeSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "tls",
			Name:      "ca_certificate_not_before_time_seconds",
			Help:      "The value of the \"Not Before\" field of the TLS CA certificate.",
		},
		[]string{"subject", "serial_number", "certificate_usage"},
	)
	tlsCACertificateNotAfterTimeSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "tls",
			Name:      "ca_certificate_not_after_time_seconds",
			Help:      "The value of the \"Not After\" field of the TLS CA certificate.",
		},
		[]string{"subject", "serial_number", "certificate_usage"},
	)
)

type caCertMetricKey struct {
	subject      string
	serialNumber string
}

func registerTLSCAPrometheusMetrics() {
	tlsCAPrometheusMetrics.Do(func() {
		prometheus.MustRegister(tlsCACertificateNotBeforeTimeSeconds)
		prometheus.MustRegister(tlsCACertificateNotAfterTimeSeconds)
	})
}

func parseCertificateAuthoritiesPEM(pemCerts []byte) ([]*x509.Certificate, bool) {
	var certs []*x509.Certificate
	for len(pemCerts) > 0 {
		var block *pem.Block
		block, pemCerts = pem.Decode(pemCerts)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		certs = append(certs, cert)
	}
	return certs, len(certs) > 0
}

func setCACertificateExpiryMetrics(certs []*x509.Certificate, certificateUsage string) map[caCertMetricKey]struct{} {
	registerTLSCAPrometheusMetrics()
	keys := make(map[caCertMetricKey]struct{}, len(certs))
	for _, cert := range certs {
		key := caCertMetricKey{
			subject:      cert.Subject.String(),
			serialNumber: cert.SerialNumber.Text(16),
		}
		keys[key] = struct{}{}
		tlsCACertificateNotBeforeTimeSeconds.WithLabelValues(key.subject, key.serialNumber, certificateUsage).Set(float64(cert.NotBefore.UnixNano()) / 1e9)
		tlsCACertificateNotAfterTimeSeconds.WithLabelValues(key.subject, key.serialNumber, certificateUsage).Set(float64(cert.NotAfter.UnixNano()) / 1e9)
	}
	return keys
}

// NewCertPoolFromPEM parses PEM-encoded CA certificates into an
// *x509.CertPool and records Prometheus expiration metrics for each
// loaded CA certificate.
func NewCertPoolFromPEM(pemCerts []byte, certificateUsage string) (*x509.CertPool, error) {
	certs, ok := parseCertificateAuthoritiesPEM(pemCerts)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "Invalid certificate authorities")
	}
	pool := x509.NewCertPool()
	for _, cert := range certs {
		pool.AddCert(cert)
	}
	setCACertificateExpiryMetrics(certs, certificateUsage)
	return pool, nil
}

// RotatingCertPool provides an up-to-date X.509 certificate authority
// pool loaded from PEM files on disk.
type RotatingCertPool struct {
	certFiles        []string
	certificateUsage string

	pool             atomic.Pointer[x509.CertPool]
	loadLock         sync.Mutex
	certData         [][]byte
	activeMetricKeys map[caCertMetricKey]struct{}
}

// NewRotatingCertPool creates a RotatingCertPool that loads certificate
// authorities from the provided PEM file paths and records expiration
// metrics tagged with certificateUsage (e.g., "client" or "server").
func NewRotatingCertPool(certFiles []string, certificateUsage string) *RotatingCertPool {
	copiedFiles := make([]string, len(certFiles))
	copy(copiedFiles, certFiles)
	return &RotatingCertPool{
		certFiles:        copiedFiles,
		certificateUsage: certificateUsage,
	}
}

// NewRotatingCertPoolFromConfiguration validates the file-based
// certificate authorities configuration, performs the initial load from
// disk, and returns the RotatingCertPool along with its validated
// refresh interval.
//
// Callers are responsible for invoking RefreshOnInterval to keep the
// pool up to date.
func NewRotatingCertPoolFromConfiguration(configuration *pb.CertificateAuthoritiesFiles, certificateUsage string) (*RotatingCertPool, time.Duration, error) {
	if configuration == nil {
		return nil, 0, status.Error(codes.InvalidArgument, "No certificate authorities files configuration provided")
	}
	if len(configuration.CertificatePaths) == 0 {
		return nil, 0, status.Error(codes.InvalidArgument, "No certificate authority file paths provided")
	}
	if err := configuration.RefreshInterval.CheckValid(); err != nil {
		return nil, 0, StatusWrapWithCode(err, codes.InvalidArgument, "Failed to parse refresh interval")
	}
	refreshInterval := configuration.RefreshInterval.AsDuration()
	if refreshInterval <= 0 {
		return nil, 0, status.Error(codes.InvalidArgument, "Refresh interval must be positive")
	}

	certPool := NewRotatingCertPool(configuration.CertificatePaths, certificateUsage)
	if err := certPool.LoadCertPool(); err != nil {
		return nil, 0, StatusWrapWithCode(err, codes.InvalidArgument, "Failed to initialize certificate authorities")
	}
	return certPool, refreshInterval, nil
}

// GetCertPool returns the most recently loaded valid *x509.CertPool.
func (r *RotatingCertPool) GetCertPool() *x509.CertPool {
	return r.pool.Load()
}

// LoadCertPool reads all configured PEM files from disk and updates the
// certificate pool if any file's contents have changed. If reading or
// parsing any file fails, the previously loaded certificate pool is
// retained and an error is returned.
func (r *RotatingCertPool) LoadCertPool() error {
	if len(r.certFiles) == 0 {
		return status.Error(codes.InvalidArgument, "No certificate authority file paths provided")
	}

	allData := make([][]byte, len(r.certFiles))
	for i, path := range r.certFiles {
		data, err := os.ReadFile(path)
		if err != nil {
			return StatusWrapf(err, "Failed to read certificate authority file %#v", path)
		}
		allData[i] = data
	}

	r.loadLock.Lock()
	defer r.loadLock.Unlock()

	// Skip updating if none of the files have changed.
	if len(r.certData) == len(allData) {
		unchanged := true
		for i := range allData {
			if !bytes.Equal(r.certData[i], allData[i]) {
				unchanged = false
				break
			}
		}
		if unchanged {
			return nil
		}
	}

	// Parse all PEM bundles into a fresh certificate pool.
	pool := x509.NewCertPool()
	var parsedCerts []*x509.Certificate
	for i, data := range allData {
		certs, ok := parseCertificateAuthoritiesPEM(data)
		if !ok {
			return status.Errorf(codes.InvalidArgument, "Invalid certificate authority file %#v", r.certFiles[i])
		}
		for _, cert := range certs {
			pool.AddCert(cert)
		}
		parsedCerts = append(parsedCerts, certs...)
	}

	newMetricKeys := setCACertificateExpiryMetrics(parsedCerts, r.certificateUsage)
	for oldKey := range r.activeMetricKeys {
		if _, stillPresent := newMetricKeys[oldKey]; !stillPresent {
			tlsCACertificateNotBeforeTimeSeconds.DeleteLabelValues(oldKey.subject, oldKey.serialNumber, r.certificateUsage)
			tlsCACertificateNotAfterTimeSeconds.DeleteLabelValues(oldKey.subject, oldKey.serialNumber, r.certificateUsage)
		}
	}

	r.pool.Store(pool)
	r.certData = allData
	r.activeMetricKeys = newMetricKeys
	return nil
}

// RefreshOnInterval periodically reloads the certificate authority pool
// on the specified interval until ctx is canceled. On reload failures,
// errors are logged and the previously loaded pool is retained.
func (r *RotatingCertPool) RefreshOnInterval(ctx context.Context, clock clock.Clock, refreshInterval time.Duration) {
	ticker, t := clock.NewTicker(refreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-t:
			if err := r.LoadCertPool(); err != nil {
				log.Printf("Failed to reload %s certificate authorities: %v", r.certificateUsage, err)
			}
		case <-ctx.Done():
			return
		}
	}
}
