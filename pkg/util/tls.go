package util

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

var (
	cipherSuiteIDs = map[string]uint16{}

	tlsPrometheusMetrics sync.Once

	tlsCertificateUsageClient = "client"
	tlsCertificateUsageServer = "server"

	tlsCertificateNotBeforeTimeSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "tls",
			Name:      "certificate_not_before_time_seconds",
			Help:      "The value of the \"Not Before\" field of the TLS certificate.",
		},
		[]string{"dns_name", "uri", "ip_address", "certificate_usage"},
	)
	tlsCertificateNotAfterTimeSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "tls",
			Name:      "certificate_not_after_time_seconds",
			Help:      "The value of the \"Not After\" field of the TLS certificate.",
		},
		[]string{"dns_name", "uri", "ip_address", "certificate_usage"},
	)
)

func init() {
	// Initialize the map of cipher suite IDs based on the ciphers
	// supported by the Go TLS library.
	for _, cipherSuite := range tls.CipherSuites() {
		cipherSuiteIDs[cipherSuite.Name] = cipherSuite.ID
	}
}

func getBaseTLSConfig(cipherSuites []string) (*tls.Config, error) {
	tlsConfig := tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	// Resolve all provided cipher suite names.
	for _, cipherSuite := range cipherSuites {
		id, ok := cipherSuiteIDs[cipherSuite]
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "Unsupported cipher suite: %#v", cipherSuite)
		}
		tlsConfig.CipherSuites = append(tlsConfig.CipherSuites, id)
	}

	return &tlsConfig, nil
}

func updateTLSCertificateExpiry(cert *tls.Certificate, certificateUsage string) error {
	// Expose Prometheus metrics on certificate expiration.
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return err
	}
	for _, dnsName := range leaf.DNSNames {
		tlsCertificateNotBeforeTimeSeconds.WithLabelValues(dnsName, "", "", certificateUsage).Set(float64(leaf.NotBefore.UnixNano()) / 1e9)
		tlsCertificateNotAfterTimeSeconds.WithLabelValues(dnsName, "", "", certificateUsage).Set(float64(leaf.NotAfter.UnixNano()) / 1e9)
	}
	for _, uri := range leaf.URIs {
		uriStr := uri.String()
		tlsCertificateNotBeforeTimeSeconds.WithLabelValues("", uriStr, "", certificateUsage).Set(float64(leaf.NotBefore.UnixNano()) / 1e9)
		tlsCertificateNotAfterTimeSeconds.WithLabelValues("", uriStr, "", certificateUsage).Set(float64(leaf.NotAfter.UnixNano()) / 1e9)
	}
	for _, ip := range leaf.IPAddresses {
		ipStr := ip.String()
		tlsCertificateNotBeforeTimeSeconds.WithLabelValues("", "", ipStr, certificateUsage).Set(float64(leaf.NotBefore.UnixNano()) / 1e9)
		tlsCertificateNotAfterTimeSeconds.WithLabelValues("", "", ipStr, certificateUsage).Set(float64(leaf.NotAfter.UnixNano()) / 1e9)
	}
	return nil
}

func refreshTLSCertOnInterval(cert *RotatingTLSCertificate, refreshInterval *durationpb.Duration, certificateUsage string) error {
	if err := cert.LoadCertificate(); err != nil {
		return err
	}
	updateTLSCertificateExpiry(cert.GetCertificate(), certificateUsage)

	if err := refreshInterval.CheckValid(); err != nil {
		return StatusWrap(err, "Failed to parse refresh interval")
	}

	// TODO: Run this as part of the program.Group, so that it gets
	// cleaned up upon shutdown.
	go func() {
		t := time.NewTicker(refreshInterval.AsDuration())
		for {
			<-t.C
			if err := cert.LoadCertificate(); err != nil {
				// Don't fail or break the existing TLS creds, since it is likely still functioning.
				// Hope that at the next refresh interval the certificate may be valid.
				log.Printf("Failed to reload %s certificate: %v", certificateUsage, err)
			} else {
				// Update expiry when we load a new certificate
				updateTLSCertificateExpiry(cert.GetCertificate(), certificateUsage)
			}
		}
	}()

	return nil
}

func registerTLSCertificate(tlsKeyPair *pb.X509KeyPair, certificateUsage string) (func() *tls.Certificate, error) {
	switch keyPair := tlsKeyPair.KeyPair.(type) {
	case *pb.X509KeyPair_Inline_:
		cert, err := tls.X509KeyPair([]byte(keyPair.Inline.Certificate), []byte(keyPair.Inline.PrivateKey))
		if err != nil {
			return nil, StatusWrap(err, "Invalid certificate or private key")
		}
		updateTLSCertificateExpiry(&cert, certificateUsage)
		return func() *tls.Certificate { return &cert }, nil

	case *pb.X509KeyPair_Files_:
		cert := NewRotatingTLSCertificate(keyPair.Files.CertificatePath, keyPair.Files.PrivateKeyPath)
		if err := refreshTLSCertOnInterval(cert, keyPair.Files.RefreshInterval, certificateUsage); err != nil {
			return nil, StatusWrap(err, "Failed to initialize certificate")
		}
		return cert.GetCertificate, nil
	default:
		return nil, errors.New("unexpected key-pair type")
	}
}

func newVerifyConnectionFunc(
	getRootCAs func() *x509.CertPool,
	fallbackServerName string,
	skipHostnameVerification bool,
	additionalPeerVerifier func(*x509.Certificate) error,
) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return errors.New("tls: server sent no certificates")
		}
		var roots *x509.CertPool
		if getRootCAs != nil {
			roots = getRootCAs()
			if roots == nil {
				return errors.New("tls: no root certificate authorities loaded")
			}
		}
		opts := x509.VerifyOptions{
			Intermediates: x509.NewCertPool(),
			Roots:         roots,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
		if !skipHostnameVerification {
			dnsName := cs.ServerName
			if dnsName == "" {
				dnsName = fallbackServerName
			}
			opts.DNSName = dnsName
		}
		for _, cert := range cs.PeerCertificates[1:] {
			opts.Intermediates.AddCert(cert)
		}
		if _, err := cs.PeerCertificates[0].Verify(opts); err != nil {
			return err
		}
		if additionalPeerVerifier != nil {
			return additionalPeerVerifier(cs.PeerCertificates[0])
		}
		return nil
	}
}

// NewTLSConfigAndRotatingRootCAsFromClientConfigurationWithPeerVerifier creates
// a TLS configuration object based on parameters specified in a Protobuf
// message for use with a TLS client, without starting a background goroutine
// for rotating server certificate authorities.
//
// When file-based server certificate authorities are configured, the
// returned RotatingCertPool and positive refresh interval are non-zero,
// and the caller is responsible for running RefreshOnInterval on the
// pool.
//
// When configuration.ServerCertificateValidation specifies a JMESPath
// expression, additionalPeerVerifier must be non-nil (typically
// constructed via pkg/x509.NewServerCertificateVerifierFromConfiguration)
// so that server certificate validation is never silently ignored.
func NewTLSConfigAndRotatingRootCAsFromClientConfigurationWithPeerVerifier(
	configuration *pb.ClientConfiguration,
	additionalPeerVerifier func(*x509.Certificate) error,
) (*tls.Config, *RotatingCertPool, time.Duration, error) {
	tlsPrometheusMetrics.Do(func() {
		prometheus.MustRegister(tlsCertificateNotAfterTimeSeconds)
		prometheus.MustRegister(tlsCertificateNotBeforeTimeSeconds)
	})

	if configuration == nil {
		return nil, nil, 0, nil
	}

	var skipHostnameVerification bool
	if validation := configuration.ServerCertificateValidation; validation != nil {
		skipHostnameVerification = validation.SkipHostnameVerification
		if skipHostnameVerification && validation.ValidationJmespathExpression == nil {
			return nil, nil, 0, status.Error(codes.InvalidArgument, "Cannot skip hostname verification without specifying a validation JMESPath expression")
		}
		if validation.ValidationJmespathExpression != nil && additionalPeerVerifier == nil {
			return nil, nil, 0, status.Error(codes.InvalidArgument, "Server certificate validation JMESPath expression requires a peer verifier")
		}
	}

	tlsConfig, err := getBaseTLSConfig(configuration.CipherSuites)
	if err != nil {
		return nil, nil, 0, err
	}
	tlsConfig.ServerName = configuration.ServerName

	// No client TLS is used when this is unset.
	if configuration.ClientKeyPair != nil {
		getLatestCert, err := registerTLSCertificate(configuration.ClientKeyPair, tlsCertificateUsageClient)
		if err != nil {
			return nil, nil, 0, StatusWrapWithCode(err, codes.InvalidArgument, "Failed to configure client TLS")
		}
		tlsConfig.GetClientCertificate = func(chi *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return getLatestCert(), nil
		}
	}

	if configuration.ServerCertificateAuthorities != "" && configuration.ServerCertificateAuthoritiesFiles != nil {
		return nil, nil, 0, status.Error(codes.InvalidArgument, "Cannot specify both inline and file-based server certificate authorities")
	}

	var getRootCAs func() *x509.CertPool
	var rotatingPool *RotatingCertPool
	var refreshInterval time.Duration
	if serverCAs := configuration.ServerCertificateAuthorities; serverCAs != "" {
		// Don't use the default root CA list. Use the ones
		// provided in the configuration instead.
		pool, err := NewCertPoolFromPEM([]byte(serverCAs), tlsCertificateUsageServer)
		if err != nil {
			return nil, nil, 0, status.Error(codes.InvalidArgument, "Invalid server certificate authorities")
		}
		tlsConfig.RootCAs = pool
		getRootCAs = func() *x509.CertPool { return pool }
	} else if serverCAsFiles := configuration.ServerCertificateAuthoritiesFiles; serverCAsFiles != nil {
		var err error
		rotatingPool, refreshInterval, err = NewRotatingCertPoolFromConfiguration(serverCAsFiles, tlsCertificateUsageServer)
		if err != nil {
			return nil, nil, 0, StatusWrapWithCode(err, codes.InvalidArgument, "Failed to configure server certificate authorities")
		}
		getRootCAs = rotatingPool.GetCertPool
	}

	if rotatingPool != nil || skipHostnameVerification {
		tlsConfig.InsecureSkipVerify = true
		tlsConfig.VerifyConnection = newVerifyConnectionFunc(getRootCAs, configuration.ServerName, skipHostnameVerification, additionalPeerVerifier)
	} else if additionalPeerVerifier != nil {
		tlsConfig.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("tls: server sent no certificates")
			}
			return additionalPeerVerifier(cs.PeerCertificates[0])
		}
	}

	return tlsConfig, rotatingPool, refreshInterval, nil
}

// NewTLSConfigAndRotatingRootCAsFromClientConfiguration creates a TLS
// configuration object based on parameters specified in a Protobuf
// message for use with a TLS client, without starting a background
// goroutine for rotating server certificate authorities.
//
// Callers that support server_certificate_validation should use
// NewTLSConfigAndRotatingRootCAsFromClientConfigurationWithPeerVerifier
// or pkg/x509.NewTLSConfigFromClientConfiguration instead.
func NewTLSConfigAndRotatingRootCAsFromClientConfiguration(configuration *pb.ClientConfiguration) (*tls.Config, *RotatingCertPool, time.Duration, error) {
	return NewTLSConfigAndRotatingRootCAsFromClientConfigurationWithPeerVerifier(configuration, nil)
}

// NewTLSConfigFromClientConfiguration creates a TLS configuration
// object based on parameters specified in a Protobuf message for use
// with a TLS client. This Protobuf message is embedded in Buildbarn
// configuration files.
func NewTLSConfigFromClientConfiguration(configuration *pb.ClientConfiguration) (*tls.Config, error) {
	tlsConfig, rotatingPool, refreshInterval, err := NewTLSConfigAndRotatingRootCAsFromClientConfiguration(configuration)
	if err != nil {
		return nil, err
	}
	if rotatingPool != nil {
		// TODO: Run this as part of the program.Group, so that it gets
		// cleaned up upon shutdown.
		go rotatingPool.RefreshOnInterval(context.Background(), clock.SystemClock, refreshInterval)
	}
	return tlsConfig, nil
}

// NewTLSConfigFromServerConfiguration creates a TLS configuration
// object based on parameters specified in a Protobuf message for use
// with a TLS server. This Protobuf message is embedded in Buildbarn
// configuration files.
func NewTLSConfigFromServerConfiguration(configuration *pb.ServerConfiguration, requestClientCertificate bool) (*tls.Config, error) {
	tlsPrometheusMetrics.Do(func() {
		prometheus.MustRegister(tlsCertificateNotAfterTimeSeconds)
		prometheus.MustRegister(tlsCertificateNotBeforeTimeSeconds)
	})

	if configuration == nil {
		return nil, nil
	}

	tlsConfig, err := getBaseTLSConfig(configuration.CipherSuites)
	if err != nil {
		return nil, err
	}
	if requestClientCertificate {
		tlsConfig.ClientAuth = tls.RequestClientCert
	}

	if configuration.ServerKeyPair == nil {
		return nil, StatusWrapWithCode(err, codes.InvalidArgument, "Missing server_key_pair configuration")
	}

	// Require the use of server-side certificates.
	getLatestCert, err := registerTLSCertificate(configuration.ServerKeyPair, tlsCertificateUsageServer)
	if err != nil {
		return nil, StatusWrapWithCode(err, codes.InvalidArgument, "Failed to configure server TLS")
	}
	tlsConfig.GetCertificate = func(chi *tls.ClientHelloInfo) (*tls.Certificate, error) {
		return getLatestCert(), nil
	}

	return tlsConfig, nil
}
