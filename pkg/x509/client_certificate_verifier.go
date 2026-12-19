package x509

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/eviction"
	"github.com/buildbarn/bb-storage/pkg/jmespath"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ClientCertificateVerifier can be used to verify X.509 client
// certificates. Furthermore, it can construct authentication metadata
// that contains attributes specified in the client certificate (e.g.,
// DNS names or email addresses).
type ClientCertificateVerifier struct {
	clientCAs         *x509.CertPool
	clock             clock.Clock
	validator         *jmespath.Expression
	metadataExtractor *jmespath.Expression

	maximumCacheSize     int
	maximumCacheDuration time.Duration

	lock          sync.Mutex
	cachedResults map[ClientCertificateVerifierCacheKey]cachedVerification
	evictionSet   eviction.Set[ClientCertificateVerifierCacheKey]
}

// ClientCertificateVerifierCacheKey is the key under which a verified
// certificate chain is cached: a hash of the DER encoding of every
// certificate the client presented.
type ClientCertificateVerifierCacheKey [sha256.Size]byte

type cachedVerification struct {
	expirationTime time.Time
	authMetadata   *auth.AuthenticationMetadata
}

// NewClientCertificateVerifier creates a ClientCertificateVerifier that
// verifies X.509 client certificates using the provided certificate
// authorities. Authentication metadata is constructed using the
// provided JMESPath expression.
//
// If maximumCacheSize is positive, up to that many successfully
// verified chains are cached, for at most maximumCacheDuration and
// never beyond the expiration of a certificate in the verified chain.
// Failed verifications are never cached.
func NewClientCertificateVerifier(clientCAs *x509.CertPool, clock clock.Clock, validator, metadataExtractor *jmespath.Expression, evictionSet eviction.Set[ClientCertificateVerifierCacheKey], maximumCacheSize int, maximumCacheDuration time.Duration) *ClientCertificateVerifier {
	return &ClientCertificateVerifier{
		clientCAs:         clientCAs,
		clock:             clock,
		validator:         validator,
		metadataExtractor: metadataExtractor,

		maximumCacheSize:     maximumCacheSize,
		maximumCacheDuration: maximumCacheDuration,

		cachedResults: map[ClientCertificateVerifierCacheKey]cachedVerification{},
		evictionSet:   evictionSet,
	}
}

// VerifyClientCertificate verifies that a chain of certificates
// provided by a client are valid. Upon success, authentication metadata
// that's based on attributes of the certificate is returned.
func (v *ClientCertificateVerifier) VerifyClientCertificate(certs []*x509.Certificate) (*auth.AuthenticationMetadata, error) {
	if len(certs) == 0 {
		return nil, status.Error(codes.Unauthenticated, "Client provided no X.509 client certificate")
	}
	now := v.clock.Now()
	if v.maximumCacheSize <= 0 {
		authMetadata, _, err := v.verify(certs, now)
		return authMetadata, err
	}

	key := getCacheKey(certs)
	v.lock.Lock()
	if entry, ok := v.cachedResults[key]; ok {
		if now.Before(entry.expirationTime) {
			v.evictionSet.Touch(key)
			v.lock.Unlock()
			return entry.authMetadata, nil
		}
	}
	v.lock.Unlock()

	authMetadata, chainExpirationTime, err := v.verify(certs, now)
	if err != nil {
		return nil, err
	}
	expirationTime := now.Add(v.maximumCacheDuration)
	if chainExpirationTime.Before(expirationTime) {
		expirationTime = chainExpirationTime
	}

	v.lock.Lock()
	if _, ok := v.cachedResults[key]; ok {
		v.evictionSet.Touch(key)
	} else {
		for len(v.cachedResults) >= v.maximumCacheSize {
			delete(v.cachedResults, v.evictionSet.Peek())
			v.evictionSet.Remove()
		}
		v.evictionSet.Insert(key)
	}
	v.cachedResults[key] = cachedVerification{
		expirationTime: expirationTime,
		authMetadata:   authMetadata,
	}
	v.lock.Unlock()
	return authMetadata, nil
}

func getCacheKey(certs []*x509.Certificate) ClientCertificateVerifierCacheKey {
	// Prefix every certificate with its length, so that different
	// chains cannot hash the same.
	hasher := sha256.New()
	var length [8]byte
	for _, cert := range certs {
		binary.BigEndian.PutUint64(length[:], uint64(len(cert.Raw)))
		hasher.Write(length[:])
		hasher.Write(cert.Raw)
	}
	var key ClientCertificateVerifierCacheKey
	hasher.Sum(key[:0])
	return key
}

// verify performs the actual verification of a certificate chain. Upon
// success, it also returns the time at which the first certificate in
// the verified chain to expire does so.
func (v *ClientCertificateVerifier) verify(certs []*x509.Certificate, now time.Time) (*auth.AuthenticationMetadata, time.Time, error) {
	opts := x509.VerifyOptions{
		Roots:         v.clientCAs,
		CurrentTime:   now,
		Intermediates: x509.NewCertPool(),
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	for _, cert := range certs[1:] {
		opts.Intermediates.AddCert(cert)
	}
	chains, err := certs[0].Verify(opts)
	if err != nil {
		return nil, time.Time{}, util.StatusWrapWithCode(err, codes.Unauthenticated, "Cannot validate X.509 client certificate")
	}
	chainExpirationTime := certs[0].NotAfter
	for _, cert := range chains[0] {
		if cert.NotAfter.Before(chainExpirationTime) {
			chainExpirationTime = cert.NotAfter
		}
	}

	searchContext := getClientCertificateJMESPathSearchContext(certs[0])

	// Validate the client cert matches our expectations.
	validationResult, err := v.validator.Search(searchContext)
	if err != nil {
		return nil, time.Time{}, util.StatusWrapWithCode(err, codes.Unauthenticated, "Cannot validate X.509 client certificate claims")
	}
	if validationResult != true {
		return nil, time.Time{}, status.Error(codes.Unauthenticated, "Rejected X.509 client certificate claims")
	}

	// Extract metadata from the client cert.
	metadataRaw, err := v.metadataExtractor.Search(searchContext)
	if err != nil {
		return nil, time.Time{}, util.StatusWrapWithCode(err, codes.Unauthenticated, "Cannot extract metadata from X.509 client certificate")
	}

	authMetadata, err := auth.NewAuthenticationMetadataFromRaw(metadataRaw)
	if err != nil {
		return nil, time.Time{}, err
	}
	return authMetadata, chainExpirationTime, nil
}

func getClientCertificateJMESPathSearchContext(cert *x509.Certificate) map[string]any {
	// We have to go through this copying and json dance in order to
	// ensure that we don't replace [] with null, and that we have the proper
	// types needed for JMESPath to search over without typing failures.

	dnsNames := make([]any, 0, len(cert.DNSNames))
	for _, d := range cert.DNSNames {
		dnsNames = append(dnsNames, d)
	}
	emailAddresses := make([]any, 0, len(cert.EmailAddresses))
	for _, e := range cert.EmailAddresses {
		emailAddresses = append(emailAddresses, e)
	}

	uris := make([]any, 0, len(cert.URIs))
	for _, e := range cert.URIs {
		uris = append(uris, e.String())
	}

	// The data structure that users can search over
	searchContext := map[string]any{
		"dnsNames":       dnsNames,
		"emailAddresses": emailAddresses,
		"uris":           uris,
	}

	return searchContext
}
