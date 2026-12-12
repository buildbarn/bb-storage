package x509

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/jmespath"
	"github.com/buildbarn/bb-storage/pkg/program"
	tls_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/x509"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewClientCertificateVerifierFromConfiguration creates a new X.509
// client certificate verifier based on options provided in a
// configuration file.
func NewClientCertificateVerifierFromConfiguration(configuration *pb.ClientCertificateVerifierConfiguration, group program.Group) (*ClientCertificateVerifier, error) {
	if configuration == nil {
		return nil, status.Error(codes.InvalidArgument, "No client certificate verifier configuration provided")
	}
	if configuration.ClientCertificateAuthorities != "" && configuration.ClientCertificateAuthoritiesFiles != nil {
		return nil, status.Error(codes.InvalidArgument, "Cannot specify both inline and file-based client certificate authorities")
	}

	var getClientCAs func() *x509.CertPool
	var rotatingPool *util.RotatingCertPool
	var refreshInterval time.Duration
	if configuration.ClientCertificateAuthoritiesFiles != nil {
		var err error
		rotatingPool, refreshInterval, err = util.NewRotatingCertPoolFromConfiguration(configuration.ClientCertificateAuthoritiesFiles, "client")
		if err != nil {
			return nil, util.StatusWrapWithCode(err, codes.InvalidArgument, "Failed to configure client certificate authorities")
		}
		getClientCAs = rotatingPool.GetCertPool
	} else {
		clientCAs, err := util.NewCertPoolFromPEM([]byte(configuration.ClientCertificateAuthorities), "client")
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "Failed to parse client certificate authorities")
		}
		getClientCAs = func() *x509.CertPool { return clientCAs }
	}

	validator, err := jmespath.NewExpressionFromConfiguration(configuration.ValidationJmespathExpression, group, clock.SystemClock)
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to compile validation JMESPath expression")
	}
	metadataExtractor, err := jmespath.NewExpressionFromConfiguration(configuration.MetadataExtractionJmespathExpression, group, clock.SystemClock)
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to compile metadata extraction JMESPath expression")
	}

	if rotatingPool != nil {
		group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			rotatingPool.RefreshOnInterval(ctx, clock.SystemClock, refreshInterval)
			return nil
		})
	}

	return NewDynamicClientCertificateVerifier(
		getClientCAs,
		clock.SystemClock,
		validator,
		metadataExtractor,
	), nil
}

// NewServerCertificateVerifierFromConfiguration creates a
// ServerCertificateVerifier based on options provided in a
// configuration file. Returns (nil, nil) when no server certificate
// validation is configured.
func NewServerCertificateVerifierFromConfiguration(configuration *tls_pb.ServerCertificateValidation, group program.Group) (*ServerCertificateVerifier, error) {
	if configuration == nil {
		return nil, nil
	}
	if configuration.ValidationJmespathExpression == nil {
		if configuration.SkipHostnameVerification {
			return nil, status.Error(codes.InvalidArgument, "Cannot skip hostname verification without specifying a validation JMESPath expression")
		}
		return nil, nil
	}

	validator, err := jmespath.NewExpressionFromConfiguration(configuration.ValidationJmespathExpression, group, clock.SystemClock)
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.InvalidArgument, "Failed to compile validation JMESPath expression")
	}

	return NewServerCertificateVerifier(configuration.SkipHostnameVerification, validator)
}

// NewTLSConfigFromClientConfiguration creates a TLS configuration
// object based on parameters specified in a Protobuf message for use
// with a TLS client, including optional server certificate validation
// and rotating server certificate authorities.
func NewTLSConfigFromClientConfiguration(configuration *tls_pb.ClientConfiguration, group program.Group) (*tls.Config, error) {
	if configuration == nil {
		return nil, nil
	}

	serverCertVerifier, err := NewServerCertificateVerifierFromConfiguration(configuration.ServerCertificateValidation, group)
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to create server certificate verifier")
	}

	var peerVerifier func(*x509.Certificate) error
	if serverCertVerifier != nil {
		peerVerifier = serverCertVerifier.VerifyServerCertificate
	}

	tlsConfig, rotatingPool, refreshInterval, err := util.NewTLSConfigAndRotatingRootCAsFromClientConfigurationWithPeerVerifier(configuration, peerVerifier)
	if err != nil {
		return nil, err
	}

	if rotatingPool != nil {
		group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			rotatingPool.RefreshOnInterval(ctx, clock.SystemClock, refreshInterval)
			return nil
		})
	}

	return tlsConfig, nil
}
