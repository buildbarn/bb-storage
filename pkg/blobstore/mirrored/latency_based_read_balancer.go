package mirrored

import (
	"context"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/random"
)

const maximumProbabilityStep = 0.1

type latencyBasedReadBalancer struct {
	clock            clock.Clock
	generator        random.ThreadSafeGenerator
	adaptationPeriod time.Duration

	lock                sync.Mutex
	backendAProbability float64
	lastObservation     time.Time
}

// NewLatencyBasedReadBalancer creates a ReadBalancer that gradually
// shifts reads towards the backend with the lowest observed FindMissing()
// latency. The adaptation period controls how quickly reads are shifted.
func NewLatencyBasedReadBalancer(clock clock.Clock, generator random.ThreadSafeGenerator, adaptationPeriod time.Duration) ReadBalancer {
	if adaptationPeriod <= 0 {
		panic("Adaptation period must be positive")
	}
	return &latencyBasedReadBalancer{
		clock:               clock,
		generator:           generator,
		adaptationPeriod:    adaptationPeriod,
		backendAProbability: 0.5,
		lastObservation:     clock.Now(),
	}
}

func (rb *latencyBasedReadBalancer) ChooseBackend(ctx context.Context) Backend {
	rb.lock.Lock()
	backendAProbability := rb.backendAProbability
	rb.lock.Unlock()

	if rb.generator.Float64() < backendAProbability {
		return BackendA
	}
	return BackendB
}

func (rb *latencyBasedReadBalancer) ObserveFindMissing(backendA, backendB time.Duration) {
	now := rb.clock.Now()

	rb.lock.Lock()
	defer rb.lock.Unlock()

	if !now.After(rb.lastObservation) {
		return
	}
	elapsed := now.Sub(rb.lastObservation)
	rb.lastObservation = now
	step := min(float64(elapsed)/float64(rb.adaptationPeriod), maximumProbabilityStep)
	if backendA < backendB {
		rb.backendAProbability = min(rb.backendAProbability+step, 1)
	} else if backendA > backendB {
		rb.backendAProbability = max(rb.backendAProbability-step, 0)
	}
}
