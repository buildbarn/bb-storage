package x509

import (
	"crypto/x509"

	"github.com/buildbarn/bb-storage/pkg/jmespath"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ServerCertificateVerifier validates claims on the leaf X.509
// certificate presented by a remote TLS server using a JMESPath
// expression.
type ServerCertificateVerifier struct {
	skipHostnameVerification bool
	validator                *jmespath.Expression
}

// NewServerCertificateVerifier creates a ServerCertificateVerifier with
// the provided hostname verification mode and optional JMESPath
// expression.
//
// Skipping hostname verification requires a non-nil validator so that
// hostname checks cannot be disabled without replacing them with claim
// validation.
func NewServerCertificateVerifier(skipHostnameVerification bool, validator *jmespath.Expression) (*ServerCertificateVerifier, error) {
	if skipHostnameVerification && validator == nil {
		return nil, status.Error(codes.InvalidArgument, "Cannot skip hostname verification without specifying a validation JMESPath expression")
	}
	return &ServerCertificateVerifier{
		skipHostnameVerification: skipHostnameVerification,
		validator:                validator,
	}, nil
}

// SkipHostnameVerification reports whether standard DNS/IP hostname
// verification should be skipped in favor of claim verification.
func (v *ServerCertificateVerifier) SkipHostnameVerification() bool {
	return v != nil && v.skipHostnameVerification
}

// VerifyServerCertificate validates that the server leaf certificate
// satisfies the configured JMESPath expression.
func (v *ServerCertificateVerifier) VerifyServerCertificate(leaf *x509.Certificate) error {
	if v == nil || v.validator == nil {
		return nil
	}
	if leaf == nil {
		return status.Error(codes.Unauthenticated, "Server provided no X.509 server certificate")
	}

	searchContext := getCertificateJMESPathSearchContext(leaf)
	validationResult, err := v.validator.Search(searchContext)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.Unauthenticated, "Cannot validate X.509 server certificate claims")
	}
	if validationResult != true {
		return status.Error(codes.Unauthenticated, "Rejected X.509 server certificate claims")
	}
	return nil
}
