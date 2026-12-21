package mirrored

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/random"
)

type Backend int

const (
	BackendA Backend = iota
	BackendB
)

type ReadBalancingStrategy interface {
	ChooseBackend(ctx context.Context) Backend
}

type FindMissingObserver interface {
	ObserveFindMissing(backendA, backendB time.Duration)
}

type roundRobinReadBalancingStrategy struct {
	round atomic.Uint32
}

func NewRoundRobinReadBalancingStrategy() ReadBalancingStrategy {
	return &roundRobinReadBalancingStrategy{}
}

func (s *roundRobinReadBalancingStrategy) ChooseBackend(ctx context.Context) Backend {
	if s.round.Add(1)%2 == 1 {
		return BackendA
	}
	return BackendB
}

type latencyBasedReadBalancingStrategy struct {
	clock            clock.Clock
	generator        random.ThreadSafeGenerator
	adaptationPeriod time.Duration

	lock                sync.Mutex
	backendAProbability float64
	lastObservation     time.Time
}

func NewLatencyBasedReadBalancingStrategy(clock clock.Clock, generator random.ThreadSafeGenerator, adaptationPeriod time.Duration) ReadBalancingStrategy {
	return &latencyBasedReadBalancingStrategy{
		clock:               clock,
		generator:           generator,
		adaptationPeriod:    adaptationPeriod,
		backendAProbability: 0.5,
		lastObservation:     clock.Now(),
	}
}

func (s *latencyBasedReadBalancingStrategy) ChooseBackend(ctx context.Context) Backend {
	s.lock.Lock()
	backendAProbability := s.backendAProbability
	s.lock.Unlock()

	if s.generator.Float64() < backendAProbability {
		return BackendA
	}
	return BackendB
}

func (s *latencyBasedReadBalancingStrategy) ObserveFindMissing(backendA, backendB time.Duration) {
	now := s.clock.Now()

	s.lock.Lock()
	defer s.lock.Unlock()

	elapsed := min(max(now.Sub(s.lastObservation), 0), s.adaptationPeriod/10)
	s.lastObservation = now
	step := float64(elapsed) / float64(s.adaptationPeriod)
	if backendA < backendB {
		s.backendAProbability = min(s.backendAProbability+step, 1)
	} else if backendA > backendB {
		s.backendAProbability = max(s.backendAProbability-step, 0)
	}
}
