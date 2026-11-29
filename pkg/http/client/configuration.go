package client

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
	"github.com/buildbarn/bb-storage/pkg/util"
)

// NewRoundTripperFromConfiguration makes a new HTTP RoundTripper on
// parameters provided in a configuration file.
func NewRoundTripperFromConfiguration(configuration *pb.Configuration, group program.Group) (http.RoundTripper, error) {
	tlsConfig, rootCAs, err := util.NewTLSConfigFromClientConfiguration(configuration.GetTls(), clock.SystemClock, func(r func(context.Context) error) {
		group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			return r(ctx)
		})
	})
	if err != nil {
		return nil, err
	}
	defaultTransport := http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2: !configuration.GetDisableHttp2(),
		TLSClientConfig:   tlsConfig,
	}
	switch proxy := configuration.GetProxy().(type) {
	case *pb.Configuration_ProxyUrl:
		parsedProxyURL, err := url.Parse(proxy.ProxyUrl)
		if err != nil {
			return nil, util.StatusWrap(err, "Failed to parse proxy URL")
		}
		defaultTransport.Proxy = http.ProxyURL(parsedProxyURL)
	case *pb.Configuration_ProxyFromEnvironment:
		defaultTransport.Proxy = http.ProxyFromEnvironment
	}
	var roundTripper http.RoundTripper = &defaultTransport
	if tlsConfig != nil {
		roundTripper = NewCertPoolUpdatingRoundTripper(&defaultTransport, rootCAs)
	}

	if headerValues := configuration.GetAddHeaders(); len(headerValues) > 0 {
		roundTripper = NewHeaderAddingRoundTripper(roundTripper, headerValues)
	}

	if oauth2Config := configuration.GetOauth2(); oauth2Config != nil {
		if roundTripper, err = NewOAuth2AddingRoundTripper(roundTripper, oauth2Config, group); err != nil {
			return nil, util.StatusWrap(err, "Failed to create oauth2 round tripper")
		}
	}
	return roundTripper, nil
}
