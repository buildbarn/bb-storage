package client

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/buildbarn/bb-storage/pkg/util"
)

type transportWithPool struct {
	pool      *x509.CertPool
	transport *http.Transport
}

type certPoolUpdatingRoundTripper struct {
	baseTransport *http.Transport
	rootCAs       util.CertPoolProvider
	current       atomic.Pointer[transportWithPool]

	updateLock sync.Mutex
}

// NewCertPoolUpdatingRoundTripper wraps an *http.Transport so that
// whenever rootCAs returns a new *x509.CertPool pointer, a cloned
// *http.Transport configured with the updated RootCAs is swapped in for
// subsequent requests while preserving standard library TLS
// verification.
func NewCertPoolUpdatingRoundTripper(baseTransport *http.Transport, rootCAs util.CertPoolProvider) http.RoundTripper {
	initialPool := rootCAs.GetCertPool()
	r := &certPoolUpdatingRoundTripper{
		baseTransport: baseTransport,
		rootCAs:       rootCAs,
	}
	r.current.Store(&transportWithPool{
		pool:      initialPool,
		transport: cloneTransportWithCertPool(baseTransport, initialPool),
	})
	return r
}

func cloneTransportWithCertPool(base *http.Transport, pool *x509.CertPool) *http.Transport {
	clone := base.Clone()
	if clone.TLSClientConfig == nil {
		clone.TLSClientConfig = &tls.Config{}
	}
	clone.TLSClientConfig.RootCAs = pool
	return clone
}

func (r *certPoolUpdatingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	pool := r.rootCAs.GetCertPool()
	cur := r.current.Load()
	if cur.pool != pool {
		r.updateLock.Lock()
		pool = r.rootCAs.GetCertPool()
		cur = r.current.Load()
		if cur.pool != pool {
			next := &transportWithPool{
				pool:      pool,
				transport: cloneTransportWithCertPool(r.baseTransport, pool),
			}
			r.current.Store(next)
			cur.transport.CloseIdleConnections()
			cur = next
		}
		r.updateLock.Unlock()
	}
	return cur.transport.RoundTrip(req)
}
