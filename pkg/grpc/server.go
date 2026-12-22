package grpc

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"

	"github.com/buildbarn/bb-storage/pkg/program"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	grpcpb "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/buildbarn/bb-storage/pkg/util"
	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/alts"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
)

var grpcServerMetrics = sync.OnceValue(func() *grpc_prometheus.ServerMetrics {
	metrics := grpc_prometheus.NewServerMetrics(
		grpc_prometheus.WithServerHandlingTimeHistogram(
			grpc_prometheus.WithHistogramBuckets(util.DecimalExponentialBuckets(-3, 6, 2)),
		),
	)
	prometheus.MustRegister(metrics)
	return metrics
})

type serverRelayConfigWithGrpcClient struct {
	// config is never nil.
	config *grpcpb.ServerRelayConfiguration
	// grpcClient is a client created according to config.Endpoint.
	grpcClient grpc.ClientConnInterface
}

// NewServersFromConfigurationAndServe creates a series of gRPC servers
// based on a configuration stored in a list of Protobuf messages. It
// then lets all of these gRPC servers listen on the network addresses
// of UNIX socket paths provided.
func NewServersFromConfigurationAndServe(configurations []*configuration.ServerConfiguration, registrationFunc func(grpc.ServiceRegistrar), group program.Group, grpcClientFactory ClientFactory) error {
	for _, configuration := range configurations {
		// Create an authenticator for requests.
		authenticator, needsPeerTransportCredentials, requestTLSClientCertificate, err := NewAuthenticatorFromConfiguration(configuration.AuthenticationPolicy, group, grpcClientFactory)
		if err != nil {
			return err
		}

		// Default server options.
		serverMetrics := grpcServerMetrics()
		unaryInterceptors := []grpc.UnaryServerInterceptor{
			serverMetrics.UnaryServerInterceptor(),
			RequestMetadataTracingUnaryInterceptor,
		}
		streamInterceptors := []grpc.StreamServerInterceptor{
			serverMetrics.StreamServerInterceptor(),
			RequestMetadataTracingStreamInterceptor,
		}

		// Optional: Tracing attributes.
		if tracing := configuration.Tracing; len(tracing) > 0 {
			extractor := NewProtoTraceAttributesExtractor(tracing, util.DefaultErrorLogger)
			unaryInterceptors = append(unaryInterceptors, extractor.InterceptUnaryServer)
			streamInterceptors = append(streamInterceptors, extractor.InterceptStreamServer)
		}

		unaryInterceptors = append(unaryInterceptors, NewAuthenticatingUnaryInterceptor(authenticator))
		streamInterceptors = append(streamInterceptors, NewAuthenticatingStreamInterceptor(authenticator))

		serverOptions := []grpc.ServerOption{
			grpc.ChainUnaryInterceptor(unaryInterceptors...),
			grpc.ChainStreamInterceptor(streamInterceptors...),
			grpc.StatsHandler(otelgrpc.NewServerHandler()),
			// Even when not stopping gracefully, wait for
			// handlers of cancelled RPCs to return. This
			// ensures that dependencies of the server
			// (e.g., storage backends) are not terminated
			// while RPCs are still accessing them.
			grpc.WaitForHandlers(true),
		}

		// Enable TLS transport credentials if provided.
		hasCredsOption := false
		switch transportSecurity := configuration.TransportSecurity.(type) {
		case *grpcpb.ServerConfiguration_Tls:
			if tlsConfig, err := util.NewTLSConfigFromServerConfiguration(transportSecurity.Tls, requestTLSClientCertificate); err != nil {
				return err
			} else if tlsConfig != nil {
				hasCredsOption = true
				serverOptions = append(serverOptions, grpc.Creds(credentials.NewTLS(tlsConfig)))
			}
		case *grpcpb.ServerConfiguration_Alts:
			hasCredsOption = true
			altsTransportCreds := alts.NewServerCreds(alts.DefaultServerOptions())
			serverOptions = append(serverOptions, grpc.Creds(altsTransportCreds))
		}

		// Enable UNIX socket peer credentials if used in the
		// authenticator configuration.
		if needsPeerTransportCredentials {
			if hasCredsOption {
				return status.Error(codes.InvalidArgument, "Peer credentials authentication and TLS/ALTS cannot be enabled at the same time")
			}
			serverOptions = append(serverOptions, grpc.Creds(PeerTransportCredentials))
		}

		if maxRecvMsgSize := configuration.MaximumReceivedMessageSizeBytes; maxRecvMsgSize != 0 {
			serverOptions = append(serverOptions, grpc.MaxRecvMsgSize(int(maxRecvMsgSize)))
		}

		if windowSize := configuration.InitialWindowSizeBytes; windowSize != 0 {
			serverOptions = append(serverOptions, grpc.InitialWindowSize(windowSize))
		}
		if connWindowSize := configuration.InitialConnWindowSizeBytes; connWindowSize != 0 {
			serverOptions = append(serverOptions, grpc.InitialConnWindowSize(connWindowSize))
		}

		// Optional: Keepalive enforcement policy.
		if policy := configuration.KeepaliveEnforcementPolicy; policy != nil {
			minTime := policy.MinTime
			if err := minTime.CheckValid(); err != nil {
				return util.StatusWrap(err, "Failed to parse keepalive enforcement policy minimum time")
			}
			serverOptions = append(serverOptions, grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
				MinTime:             minTime.AsDuration(),
				PermitWithoutStream: policy.PermitWithoutStream,
			}))
		}

		if keepaliveParams := configuration.KeepaliveParameters; keepaliveParams != nil {
			maxConnectionIdle := keepaliveParams.MaxConnectionIdle
			if err := maxConnectionIdle.CheckValid(); err != nil {
				return util.StatusWrap(err, "Failed to parse keepalive server parameter max connection idle")
			}
			maxConnectionAge := keepaliveParams.MaxConnectionAge
			if err := maxConnectionAge.CheckValid(); err != nil {
				return util.StatusWrap(err, "Failed to parse keepalive server parameter max connection age")
			}
			maxConnectionAgeGrace := keepaliveParams.MaxConnectionAgeGrace
			if err := maxConnectionAgeGrace.CheckValid(); err != nil {
				return util.StatusWrap(err, "Failed to parse keepalive server parameter max connection age grace")
			}
			time := keepaliveParams.Time
			if err := time.CheckValid(); err != nil {
				return util.StatusWrap(err, "Failed to parse keepalive server parameter time")
			}
			timeout := keepaliveParams.Timeout
			if err := timeout.CheckValid(); err != nil {
				return util.StatusWrap(err, "Failed to parse keepalive server parameter timeout")
			}
			serverOptions = append(serverOptions, grpc.KeepaliveParams(keepalive.ServerParameters{
				MaxConnectionIdle:     maxConnectionIdle.AsDuration(),
				MaxConnectionAge:      maxConnectionAge.AsDuration(),
				MaxConnectionAgeGrace: maxConnectionAgeGrace.AsDuration(),
				Time:                  time.AsDuration(),
				Timeout:               timeout.AsDuration(),
			}))
		}

		relayConfigWithGrpcClients := make([]serverRelayConfigWithGrpcClient, len(configuration.Relays))
		for relayIdx, relay := range configuration.Relays {
			grpcClient, err := grpcClientFactory.NewClientFromConfiguration(relay.Endpoint, group)
			if err != nil {
				return util.StatusWrapf(err, "Failed to create relay RPC client %d", relayIdx+1)
			}
			relayConfigWithGrpcClients[relayIdx] = serverRelayConfigWithGrpcClient{
				config:     relay,
				grpcClient: grpcClient,
			}
		}
		if len(configuration.Relays) != 0 {
			handler, err := newRoutingStreamHandlerFromConfiguration(relayConfigWithGrpcClients)
			if err != nil {
				return err
			}
			serverOptions = append(serverOptions, grpc.UnknownServiceHandler(handler))
		}

		// Create server.
		s := grpc.NewServer(serverOptions...)
		stopFunc := s.Stop
		if configuration.StopGracefully {
			stopFunc = s.GracefulStop
		}
		group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			<-ctx.Done()
			stopFunc()
			return nil
		})
		registrationFunc(s)

		// Enable default services.
		serverMetrics.InitializeMetrics(s)
		if err := registerReflectionServer(context.Background(), s, relayConfigWithGrpcClients); err != nil {
			return util.StatusWrap(err, "Failed to create reflection service")
		}
		h := health.NewServer()
		grpc_health_v1.RegisterHealthServer(s, h)
		// TODO: Construct an API for the caller to indicate
		// when it is healthy and set this.
		h.SetServingStatus(configuration.HealthCheckService, grpc_health_v1.HealthCheckResponse_SERVING)

		if len(configuration.ListenAddresses) == 0 && len(configuration.ListenPaths) == 0 && len(configuration.ListenFileDescriptors) == 0 && len(configuration.ListenLaunchdSocketNames) == 0 {
			return status.Error(codes.InvalidArgument, "GRPC server configured without any listen addresses, paths, file descriptors or launchd socket names")
		}

		// TCP sockets.
		for _, listenAddressIter := range configuration.ListenAddresses {
			listenAddress := listenAddressIter
			sock, err := net.Listen("tcp", listenAddress)
			if err != nil {
				return util.StatusWrapf(err, "Failed to create listening socket for %#v", listenAddress)
			}
			group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				if err := s.Serve(sock); err != nil {
					return util.StatusWrapf(err, "gRPC server failed for %#v", listenAddress)
				}
				return nil
			})
		}

		// UNIX sockets.
		for _, listenPathIter := range configuration.ListenPaths {
			listenPath := listenPathIter
			if err := os.Remove(listenPath); err != nil && !os.IsNotExist(err) {
				return util.StatusWrapf(err, "Could not remove stale socket %#v", listenPath)
			}
			sock, err := net.Listen("unix", listenPath)
			if err != nil {
				return util.StatusWrapf(err, "Failed to create listening socket for %#v", listenPath)
			}
			group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				if err := s.Serve(sock); err != nil {
					return util.StatusWrapf(err, "gRPC server failed for %#v", listenPath)
				}
				return nil
			})
		}

		// Listening sockets inherited from the parent process (socket activation).
		for _, fd := range configuration.ListenFileDescriptors {
			sock, err := newListenerFromFileDescriptor(fd)
			if err != nil {
				return util.StatusWrapf(err, "Failed to use file descriptor %d as a listening socket", fd)
			}
			group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				if err := s.Serve(sock); err != nil {
					return util.StatusWrapf(err, "gRPC server failed for file descriptor %d", fd)
				}
				return nil
			})
		}

		// Listening sockets provided by launchd (socket activation on macOS).
		for _, listenLaunchdSocketName := range configuration.ListenLaunchdSocketNames {
			socks, err := newListenersFromLaunchdSocketName(listenLaunchdSocketName)
			if err != nil {
				return util.StatusWrapf(err, "Failed to activate launchd socket %#v", listenLaunchdSocketName)
			}
			for _, sock := range socks {
				group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
					if err := s.Serve(sock); err != nil {
						return util.StatusWrapf(err, "gRPC server failed for launchd socket %#v", listenLaunchdSocketName)
					}
					return nil
				})
			}
		}
	}
	return nil
}

func newListenerFromFileDescriptor(fd uint32) (net.Listener, error) {
	f := os.NewFile(uintptr(fd), fmt.Sprintf("listen-fd-%d", fd))
	if f == nil {
		return nil, status.Error(codes.InvalidArgument, "Invalid file descriptor")
	}
	// net.FileListener() duplicates the file descriptor, so the
	// original one must be closed to prevent a leak.
	defer f.Close()
	sock, err := net.FileListener(f)
	if err != nil {
		return nil, util.StatusWrap(err, "File descriptor is not a listening socket")
	}
	return sock, nil
}

func newRoutingStreamHandlerFromConfiguration(serverRelayConfigurations []serverRelayConfigWithGrpcClient) (grpc.StreamHandler, error) {
	routeTable := make(map[string]grpc.StreamHandler)
	for _, relay := range serverRelayConfigurations {
		handler := NewForwardingStreamHandler(relay.grpcClient)
		for _, service := range relay.config.Services {
			if _, ok := routeTable[service]; ok {
				return nil, status.Errorf(codes.InvalidArgument, "Duplicated gRPC relay for %v", service)
			}
			routeTable[service] = handler
		}
	}
	return NewRoutingStreamHandler(routeTable), nil
}
