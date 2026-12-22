package mirrored

import (
	"context"
	"time"
)

type Backend int

const (
	BackendA Backend = iota
	BackendB
)

type ReadBalancer interface {
	ChooseBackend(ctx context.Context) Backend
	ObserveFindMissing(backendA, backendB time.Duration)
}
