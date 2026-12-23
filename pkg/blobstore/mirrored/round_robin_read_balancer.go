package mirrored

import (
	"context"
	"sync/atomic"
	"time"
)

type roundRobinReadBalancer struct {
	round atomic.Uint32
}

// NewRoundRobinReadBalancer creates a ReadBalancer that alternates
// between both backends.
func NewRoundRobinReadBalancer() ReadBalancer {
	return &roundRobinReadBalancer{}
}

func (rb *roundRobinReadBalancer) ChooseBackend(ctx context.Context) Backend {
	if rb.round.Add(1)%2 == 1 {
		return BackendA
	}
	return BackendB
}

func (*roundRobinReadBalancer) ObserveFindMissing(backendA, backendB time.Duration) {}
