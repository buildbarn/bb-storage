package spanner

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var validTableNameRegexp = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]*$")

// IsValidTableName reports whether tableName is a valid Cloud Spanner
// SQL identifier for a blob table.
func IsValidTableName(tableName string) bool {
	return validTableNameRegexp.MatchString(tableName)
}

// TableClient abstracts the Cloud Spanner table operations required by
// SpannerBlobAccess so that unit tests can mock Spanner without a live
// database or emulator.
type TableClient interface {
	Get(ctx context.Context, key string) (lastAccessTime time.Time, data []byte, err error)
	Put(ctx context.Context, key string, lastAccessTime time.Time, data []byte) error
	FindExisting(ctx context.Context, keys []string) (map[string]time.Time, error)
	UpdateLastAccessTime(ctx context.Context, keys []string, lastAccessTime time.Time) error
	Close()
}

type spannerTableClient struct {
	client                  *spanner.Client
	tableName               string
	findExistingSQL         string
	updateLastAccessTimeSQL string
}

// NewSpannerTableClient creates a TableClient backed by a Cloud Spanner
// client operating on tableName. The table must have columns:
//
//	Key STRING(MAX) NOT NULL
//	LastAccessTime TIMESTAMP NOT NULL
//	Data BYTES(MAX) NOT NULL
func NewSpannerTableClient(client *spanner.Client, tableName string) (TableClient, error) {
	if !IsValidTableName(tableName) {
		return nil, status.Errorf(codes.InvalidArgument, "Invalid Spanner table name %#v", tableName)
	}
	return &spannerTableClient{
		client:                  client,
		tableName:               tableName,
		findExistingSQL:         fmt.Sprintf("SELECT Key, LastAccessTime FROM %s WHERE Key IN UNNEST(@keys)", tableName),
		updateLastAccessTimeSQL: fmt.Sprintf("UPDATE %s SET LastAccessTime = @lastAccessTime WHERE Key IN UNNEST(@keys)", tableName),
	}, nil
}

func (c *spannerTableClient) Get(ctx context.Context, key string) (time.Time, []byte, error) {
	row, err := c.client.Single().ReadRow(ctx, c.tableName, spanner.Key{key}, []string{"LastAccessTime", "Data"})
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound {
			return time.Time{}, nil, status.Errorf(codes.NotFound, "Blob %#v not found in Spanner", key)
		}
		return time.Time{}, nil, util.StatusWrapfWithCode(err, spanner.ErrCode(err), "Failed to read blob %#v from Spanner", key)
	}
	var lastAccessTime time.Time
	var data []byte
	if err := row.Columns(&lastAccessTime, &data); err != nil {
		return time.Time{}, nil, util.StatusWrapfWithCode(err, codes.Internal, "Failed to scan Spanner row for blob %#v", key)
	}
	return lastAccessTime, data, nil
}

func (c *spannerTableClient) Put(ctx context.Context, key string, lastAccessTime time.Time, data []byte) error {
	// Spanner encodes a nil []byte slice as SQL NULL, which would
	// violate the NOT NULL constraint on the Data column for
	// zero-byte blobs.
	if data == nil {
		data = []byte{}
	}
	mutation := spanner.InsertOrUpdate(
		c.tableName,
		[]string{"Key", "LastAccessTime", "Data"},
		[]any{key, lastAccessTime.UTC(), data},
	)
	if _, err := c.client.Apply(ctx, []*spanner.Mutation{mutation}); err != nil {
		return util.StatusWrapfWithCode(err, spanner.ErrCode(err), "Failed to write blob %#v to Spanner", key)
	}
	return nil
}

func (c *spannerTableClient) FindExisting(ctx context.Context, keys []string) (map[string]time.Time, error) {
	stmt := spanner.Statement{
		SQL: c.findExistingSQL,
		Params: map[string]any{
			"keys": keys,
		},
	}
	iter := c.client.Single().Query(ctx, stmt)
	defer iter.Stop()

	existing := make(map[string]time.Time, len(keys))
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			return existing, nil
		}
		if err != nil {
			return nil, util.StatusWrapWithCode(err, spanner.ErrCode(err), "Failed to query existing blobs from Spanner")
		}
		var key string
		var lastAccessTime time.Time
		if err := row.Columns(&key, &lastAccessTime); err != nil {
			return nil, util.StatusWrapWithCode(err, codes.Internal, "Failed to scan Spanner row")
		}
		existing[key] = lastAccessTime
	}
}

func (c *spannerTableClient) UpdateLastAccessTime(ctx context.Context, keys []string, lastAccessTime time.Time) error {
	stmt := spanner.Statement{
		SQL: c.updateLastAccessTimeSQL,
		Params: map[string]any{
			"keys":           keys,
			"lastAccessTime": lastAccessTime.UTC(),
		},
	}
	if _, err := c.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.Update(ctx, stmt)
		return err
	}); err != nil {
		return util.StatusWrapWithCode(err, spanner.ErrCode(err), "Failed to update LastAccessTime in Spanner")
	}
	return nil
}

func (c *spannerTableClient) Close() {
	c.client.Close()
}
