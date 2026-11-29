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

// CertPoolRefreshInterval is the interval at which file-based CA
// certificate bundles are reloaded from disk.
const CertPoolRefreshInterval = 300 * time.Second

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

// CertPoolProvider provides an X.509 certificate authority pool.
type CertPoolProvider interface {
	GetCertPool() *x509.CertPool
}

type staticCertPoolProvider struct {
	pool *x509.CertPool
}

// NewStaticCertPoolProvider returns a CertPoolProvider that always
// returns the provided *x509.CertPool. A nil pool indicates that the
// default system certificate authorities should be used.
func NewStaticCertPoolProvider(pool *x509.CertPool) CertPoolProvider {
	return staticCertPoolProvider{pool: pool}
}

func (p staticCertPoolProvider) GetCertPool() *x509.CertPool {
	return p.pool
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

type fileCertPoolProvider struct {
	certFile         string
	certificateUsage string
	pool             atomic.Pointer[x509.CertPool]

	// Only accessed by a single writer: synchronously during
	// construction, then sequentially by the refresh goroutine.
	certData         []byte
	activeMetricKeys map[caCertMetricKey]struct{}
}

func (p *fileCertPoolProvider) GetCertPool() *x509.CertPool {
	return p.pool.Load()
}

func (p *fileCertPoolProvider) loadCertPool() error {
	data, err := os.ReadFile(p.certFile)
	if err != nil {
		return StatusWrapf(err, "Failed to read certificate authority file %#v", p.certFile)
	}

	// Skip parsing and metric updates if the file contents have not changed.
	if bytes.Equal(p.certData, data) {
		return nil
	}

	certs, ok := parseCertificateAuthoritiesPEM(data)
	if !ok {
		return status.Errorf(codes.InvalidArgument, "Invalid certificate authority file %#v", p.certFile)
	}

	pool := x509.NewCertPool()
	for _, cert := range certs {
		pool.AddCert(cert)
	}

	newMetricKeys := setCACertificateExpiryMetrics(certs, p.certificateUsage)
	for oldKey := range p.activeMetricKeys {
		if _, stillPresent := newMetricKeys[oldKey]; !stillPresent {
			tlsCACertificateNotBeforeTimeSeconds.DeleteLabelValues(oldKey.subject, oldKey.serialNumber, p.certificateUsage)
			tlsCACertificateNotAfterTimeSeconds.DeleteLabelValues(oldKey.subject, oldKey.serialNumber, p.certificateUsage)
		}
	}

	p.pool.Store(pool)
	p.certData = data
	p.activeMetricKeys = newMetricKeys
	return nil
}

// NewCertPoolProviderFromConfiguration creates a CertPoolProvider from
// an X509CertificateAuthorities configuration message.
//
// When file-based certificate authorities are configured, the initial
// bundle is loaded synchronously before returning, and runBackground is
// invoked to periodically reload the file from disk. On reload
// failures, errors are logged and the previously loaded pool is
// retained.
func NewCertPoolProviderFromConfiguration(configuration *pb.X509CertificateAuthorities, certificateUsage string, clock clock.Clock, runBackground func(func(context.Context) error)) (CertPoolProvider, error) {
	if configuration == nil {
		return nil, status.Error(codes.InvalidArgument, "No certificate authorities configuration provided")
	}

	switch ca := configuration.CertificateAuthorities.(type) {
	case *pb.X509CertificateAuthorities_Inline:
		pool, err := NewCertPoolFromPEM([]byte(ca.Inline), certificateUsage)
		if err != nil {
			return nil, err
		}
		return NewStaticCertPoolProvider(pool), nil

	case *pb.X509CertificateAuthorities_File:
		if ca.File == "" {
			return nil, status.Error(codes.InvalidArgument, "No certificate authority file path provided")
		}
		provider := &fileCertPoolProvider{
			certFile:         ca.File,
			certificateUsage: certificateUsage,
		}
		if err := provider.loadCertPool(); err != nil {
			return nil, StatusWrapWithCode(err, codes.InvalidArgument, "Failed to initialize certificate authorities")
		}
		runBackground(func(ctx context.Context) error {
			ticker, ch := clock.NewTicker(CertPoolRefreshInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ch:
					if err := provider.loadCertPool(); err != nil {
						log.Printf("Failed to reload %s certificate authorities: %v", provider.certificateUsage, err)
					}
				case <-ctx.Done():
					return nil
				}
			}
		})
		return provider, nil

	default:
		return nil, status.Error(codes.InvalidArgument, "No certificate authorities specified")
	}
}
