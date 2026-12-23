package mirrored

import (
	"context"
	"time"
)

// Backend of MirroredBlobAccess to which a read can be sent.
type Backend int

const (
	// BackendA is the first of the two mirrored backends.
	BackendA Backend = iota
	// BackendB is the second of the two mirrored backends.
	BackendB
)

// ReadBalancer is a strategy used by MirroredBlobAccess to choose which
// backend a read is sent to.
type ReadBalancer interface {
	ChooseBackend(ctx context.Context) Backend
	ObserveFindMissing(backendA, backendB time.Duration)
}
