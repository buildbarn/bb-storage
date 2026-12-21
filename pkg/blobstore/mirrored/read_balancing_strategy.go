package mirrored

import (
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
	ChooseBackend() Backend
	ReportFindMissingDurations(backendA, backendB time.Duration)
}

type roundRobinReadBalancingStrategy struct {
	round atomic.Uint32
}

func NewRoundRobinReadBalancingStrategy() ReadBalancingStrategy {
	return &roundRobinReadBalancingStrategy{}
}

func (s *roundRobinReadBalancingStrategy) ChooseBackend() Backend {
	if s.round.Add(1)%2 == 1 {
		return BackendA
	}
	return BackendB
}

func (roundRobinReadBalancingStrategy) ReportFindMissingDurations(backendA, backendB time.Duration) {}

type latencyBasedReadBalancingStrategy struct {
	clock            clock.Clock
	generator        random.ThreadSafeGenerator
	adaptationPeriod time.Duration

	lock                sync.Mutex
	backendAProbability float64
	lastReport          time.Time
}

func NewLatencyBasedReadBalancingStrategy(clock clock.Clock, generator random.ThreadSafeGenerator, adaptationPeriod time.Duration) ReadBalancingStrategy {
	return &latencyBasedReadBalancingStrategy{
		clock:               clock,
		generator:           generator,
		adaptationPeriod:    adaptationPeriod,
		backendAProbability: 0.5,
		lastReport:          clock.Now(),
	}
}

func (s *latencyBasedReadBalancingStrategy) ChooseBackend() Backend {
	s.lock.Lock()
	backendAProbability := s.backendAProbability
	s.lock.Unlock()

	if s.generator.Float64() < backendAProbability {
		return BackendA
	}
	return BackendB
}

func (s *latencyBasedReadBalancingStrategy) ReportFindMissingDurations(backendA, backendB time.Duration) {
	now := s.clock.Now()

	s.lock.Lock()
	defer s.lock.Unlock()

	elapsed := min(max(now.Sub(s.lastReport), 0), s.adaptationPeriod/10)
	s.lastReport = now
	step := float64(elapsed) / float64(s.adaptationPeriod)
	if backendA < backendB {
		s.backendAProbability = min(s.backendAProbability+step, 1)
	} else if backendA > backendB {
		s.backendAProbability = max(s.backendAProbability-step, 0)
	}
}
