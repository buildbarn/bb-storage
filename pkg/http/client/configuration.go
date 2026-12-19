package client

import (
	"context"
	"log"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
	"github.com/buildbarn/bb-storage/pkg/util"
	bb_x509 "github.com/buildbarn/bb-storage/pkg/x509"
)

// backgroundProgramGroup runs background refresh routines on
// context.Background() for callers that do not provide a program.Group.
// TODO: Thread program.Group into NewRoundTripperFromConfiguration so
// background routines are cleaned up upon shutdown.
type backgroundProgramGroup struct{}

func (backgroundProgramGroup) Go(routine program.Routine) {
	go func() {
		if err := routine(context.Background(), backgroundProgramGroup{}, backgroundProgramGroup{}); err != nil {
			log.Printf("Background HTTP client routine failed: %v", err)
		}
	}()
}

// NewRoundTripperFromConfiguration makes a new HTTP RoundTripper on
// parameters provided in a configuration file.
func NewRoundTripperFromConfiguration(configuration *pb.Configuration) (http.RoundTripper, error) {
	tlsConfig, err := bb_x509.NewTLSConfigFromClientConfiguration(configuration.GetTls(), backgroundProgramGroup{})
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

	if headerValues := configuration.GetAddHeaders(); len(headerValues) > 0 {
		roundTripper = NewHeaderAddingRoundTripper(roundTripper, headerValues)
	}

	if oauth2Config := configuration.GetOauth2(); oauth2Config != nil {
		if roundTripper, err = NewOAuth2AddingRoundTripper(roundTripper, oauth2Config); err != nil {
			return nil, util.StatusWrap(err, "Failed to create oauth2 round tripper")
		}
	}
	return roundTripper, nil
}
