package blobstore

import (
	"context"
	"sync"

	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/prometheus/client_golang/prometheus"

	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	putConcurrencyLimitingMetrics  sync.Once
	putConcurrencyLimitingInFlight = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "put_concurrency_limiting_in_flight",
			Help:      "Number of Put operations admitted by the concurrency limiter.",
		},
		[]string{"storage_type"},
	)
	putConcurrencyLimitingRejected = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "put_concurrency_limiting_rejected_total",
			Help:      "Number of Put operations rejected before entering the backend.",
		},
		[]string{"storage_type", "reason"},
	)
)

type putConcurrencyLimitingBlobAccess[T any] struct {
	BlobAccess[T]

	semaphore             *semaphore.Weighted
	maximumConcurrentPuts int64
	inFlight              prometheus.Gauge
	rejectedSaturated     prometheus.Counter
	rejectedContext       prometheus.Counter
}

// NewPutConcurrencyLimitingBlobAccess bounds complete Put operations, including
// allocation and finalization. Excess calls fail without queueing; zero disables it.
func NewPutConcurrencyLimitingBlobAccess[T any](base BlobAccess[T], maximumConcurrentPuts int64, storageType string) (BlobAccess[T], error) {
	if maximumConcurrentPuts < 0 {
		return nil, status.Error(codes.InvalidArgument, "Maximum concurrent Put operations must not be negative")
	}
	if maximumConcurrentPuts == 0 {
		return base, nil
	}
	putConcurrencyLimitingMetrics.Do(func() {
		prometheus.MustRegister(putConcurrencyLimitingInFlight)
		prometheus.MustRegister(putConcurrencyLimitingRejected)
	})
	return &putConcurrencyLimitingBlobAccess[T]{
		BlobAccess:            base,
		semaphore:             semaphore.NewWeighted(maximumConcurrentPuts),
		maximumConcurrentPuts: maximumConcurrentPuts,
		inFlight:              putConcurrencyLimitingInFlight.WithLabelValues(storageType),
		rejectedSaturated:     putConcurrencyLimitingRejected.WithLabelValues(storageType, "saturated"),
		rejectedContext:       putConcurrencyLimitingRejected.WithLabelValues(storageType, "context"),
	}, nil
}

func (ba *putConcurrencyLimitingBlobAccess[T]) Put(ctx context.Context, blobDigest digest.Digest, value T) error {
	if err := ctx.Err(); err != nil {
		ba.rejectedContext.Inc()
		return status.FromContextError(err).Err()
	}
	if !ba.semaphore.TryAcquire(1) {
		ba.rejectedSaturated.Inc()
		return status.Errorf(codes.ResourceExhausted, "Maximum number of concurrent Put operations (%d) reached", ba.maximumConcurrentPuts)
	}
	defer ba.semaphore.Release(1)
	if err := ctx.Err(); err != nil {
		ba.rejectedContext.Inc()
		return status.FromContextError(err).Err()
	}
	ba.inFlight.Inc()
	defer ba.inFlight.Dec()
	return ba.BlobAccess.Put(ctx, blobDigest, value)
}
