package spanner

import (
	"context"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/coder"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sync/semaphore"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MaximumBlobSizeBytes is Cloud Spanner's per-column BYTES(MAX) size
// limit (10 MiB). Encoded blobs exceeding this size cannot be stored
// in a single Spanner row.
const MaximumBlobSizeBytes = 10 * 1024 * 1024

type spannerBlobAccess[T any] struct {
	capabilities.Provider
	blobstore.NonPrefetchingBlobAccess

	tableClient                 TableClient
	coder                       coder.Coder[T, []byte]
	digestKeyFormat             digest.KeyFormat
	clock                       clock.Clock
	errorLogger                 util.ErrorLogger
	expirationTime              time.Duration
	minimumRefreshInterval      time.Duration
	maximumFindMissingBatchSize int
	refreshSemaphore            *semaphore.Weighted

	refreshLock      sync.RWMutex
	refreshClosed    bool
	refreshContext   context.Context
	refreshCancel    context.CancelFunc
	refreshWaitGroup sync.WaitGroup
}

// NewSpannerBlobAccess creates a generic BlobAccess[T] backed by a
// Cloud Spanner table.
//
// Reads and existence checks treat rows whose LastAccessTime is older
// than expirationTime as absent, compensating for Cloud Spanner's
// asynchronous Row Deletion Policy compaction lag. Rows whose
// LastAccessTime is at least minimumRefreshInterval old have their
// LastAccessTime refreshed asynchronously with bounded concurrency.
//
// Upon termination of terminationGroup, in-flight background refreshes
// are cancelled and drained before closing tableClient.
func NewSpannerBlobAccess[T any](
	tableClient TableClient,
	coder coder.Coder[T, []byte],
	digestKeyFormat digest.KeyFormat,
	capabilitiesProvider capabilities.Provider,
	clock clock.Clock,
	errorLogger util.ErrorLogger,
	terminationGroup program.Group,
	expirationTime time.Duration,
	minimumRefreshInterval time.Duration,
	maximumConcurrentRefreshes int64,
	maximumFindMissingBatchSize int,
) blobstore.BlobAccess[T] {
	refreshContext, refreshCancel := context.WithCancel(context.Background())
	ba := &spannerBlobAccess[T]{
		Provider:                    capabilitiesProvider,
		tableClient:                 tableClient,
		coder:                       coder,
		digestKeyFormat:             digestKeyFormat,
		clock:                       clock,
		errorLogger:                 errorLogger,
		expirationTime:              expirationTime,
		minimumRefreshInterval:      minimumRefreshInterval,
		maximumFindMissingBatchSize: maximumFindMissingBatchSize,
		refreshSemaphore:            semaphore.NewWeighted(maximumConcurrentRefreshes),
		refreshContext:              refreshContext,
		refreshCancel:               refreshCancel,
	}

	terminationGroup.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		<-ctx.Done()
		ba.refreshLock.Lock()
		ba.refreshClosed = true
		ba.refreshLock.Unlock()
		ba.refreshCancel()
		ba.refreshWaitGroup.Wait()
		ba.tableClient.Close()
		return nil
	})

	return ba
}

func (ba *spannerBlobAccess[T]) triggerRefresh(keys []string, now time.Time) {
	if !ba.refreshSemaphore.TryAcquire(1) {
		return
	}
	ba.refreshLock.RLock()
	if ba.refreshClosed {
		ba.refreshLock.RUnlock()
		ba.refreshSemaphore.Release(1)
		return
	}
	ba.refreshWaitGroup.Add(1)
	ba.refreshLock.RUnlock()

	go func() {
		defer ba.refreshWaitGroup.Done()
		defer ba.refreshSemaphore.Release(1)
		if err := ba.tableClient.UpdateLastAccessTime(ba.refreshContext, keys, now); err != nil {
			if ba.refreshContext.Err() == nil {
				ba.errorLogger.Log(util.StatusWrap(err, "Failed to refresh LastAccessTime in Spanner"))
			}
		}
	}()
}

func (ba *spannerBlobAccess[T]) Get(ctx context.Context, blobDigest digest.Digest) (T, error) {
	var zero T
	key := blobDigest.GetKey(ba.digestKeyFormat)
	lastAccessTime, data, err := ba.tableClient.Get(ctx, key)
	if err != nil {
		return zero, err
	}

	now := ba.clock.Now().UTC()
	age := now.Sub(lastAccessTime)
	if age >= ba.expirationTime {
		return zero, status.Errorf(codes.NotFound, "Blob %#v has expired", key)
	}

	val, err := ba.coder.Decode(data, blobDigest)
	if err != nil {
		return zero, util.StatusWrapWithCode(err, codes.NotFound, "Blob did not decode when read")
	}

	if age >= ba.minimumRefreshInterval {
		ba.triggerRefresh([]string{key}, now)
	}
	return val, nil
}

func (ba *spannerBlobAccess[T]) Put(ctx context.Context, blobDigest digest.Digest, value T) error {
	data, err := ba.coder.Encode(value, blobDigest)
	if err != nil {
		return err
	}
	if len(data) > MaximumBlobSizeBytes {
		return status.Errorf(codes.InvalidArgument, "Encoded blob size of %d bytes exceeds Cloud Spanner's maximum column size of %d bytes", len(data), MaximumBlobSizeBytes)
	}
	if data == nil {
		data = []byte{}
	}
	key := blobDigest.GetKey(ba.digestKeyFormat)
	return ba.tableClient.Put(ctx, key, ba.clock.Now().UTC(), data)
}

func (ba *spannerBlobAccess[T]) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	if digests.Empty() {
		return digest.EmptySet, nil
	}

	items := digests.Items()
	keysByDigestIndex := make([]string, len(items))
	uniqueKeys := make([]string, 0, len(items))
	seenKeys := make(map[string]struct{}, len(items))
	for i, blobDigest := range items {
		key := blobDigest.GetKey(ba.digestKeyFormat)
		keysByDigestIndex[i] = key
		if _, ok := seenKeys[key]; !ok {
			seenKeys[key] = struct{}{}
			uniqueKeys = append(uniqueKeys, key)
		}
	}

	now := ba.clock.Now().UTC()
	validKeys := make(map[string]struct{}, len(uniqueKeys))
	for start := 0; start < len(uniqueKeys); start += ba.maximumFindMissingBatchSize {
		end := min(start+ba.maximumFindMissingBatchSize, len(uniqueKeys))
		batchKeys := uniqueKeys[start:end]

		existing, err := ba.tableClient.FindExisting(ctx, batchKeys)
		if err != nil {
			return digest.EmptySet, err
		}

		var keysToRefresh []string
		for _, key := range batchKeys {
			lastAccessTime, ok := existing[key]
			if !ok {
				continue
			}
			age := now.Sub(lastAccessTime)
			if age >= ba.expirationTime {
				continue
			}
			validKeys[key] = struct{}{}
			if age >= ba.minimumRefreshInterval {
				keysToRefresh = append(keysToRefresh, key)
			}
		}
		if len(keysToRefresh) > 0 {
			ba.triggerRefresh(keysToRefresh, now)
		}
	}

	missing := digest.NewSetBuilder(0)
	for i, blobDigest := range items {
		if _, ok := validKeys[keysByDigestIndex[i]]; !ok {
			missing.Add(blobDigest)
		}
	}
	return missing.Build(), nil
}
