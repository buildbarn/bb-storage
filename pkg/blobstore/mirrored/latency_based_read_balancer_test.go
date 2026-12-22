package mirrored_test

import (
	"context"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/mirrored"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

type latencyBasedReadBalancerTester struct {
	clock        *mock.MockClock
	generator    *mock.MockThreadSafeGenerator
	readBalancer mirrored.ReadBalancer
}

func newLatencyBasedReadBalancerTester(t *testing.T) *latencyBasedReadBalancerTester {
	ctrl := gomock.NewController(t)
	clock := mock.NewMockClock(ctrl)
	generator := mock.NewMockThreadSafeGenerator(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	return &latencyBasedReadBalancerTester{
		clock:        clock,
		generator:    generator,
		readBalancer: mirrored.NewLatencyBasedReadBalancer(clock, generator, 100*time.Second),
	}
}

func (rt *latencyBasedReadBalancerTester) observe(now time.Time, backendA, backendB time.Duration) {
	rt.clock.EXPECT().Now().Return(now)
	rt.readBalancer.ObserveFindMissing(backendA, backendB)
}

func (rt *latencyBasedReadBalancerTester) requireBackendAProbability(t *testing.T, probability float64) {
	if probability > 0 {
		rt.generator.EXPECT().Float64().Return(probability - 1e-9)
		require.Equal(t, mirrored.BackendA, rt.readBalancer.ChooseBackend(context.Background()))
	}
	if probability < 1 {
		rt.generator.EXPECT().Float64().Return(probability + 1e-9)
		require.Equal(t, mirrored.BackendB, rt.readBalancer.ChooseBackend(context.Background()))
	}
}

func TestLatencyBasedReadBalancer(t *testing.T) {
	t.Run("InvalidAdaptationPeriod", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		clock := mock.NewMockClock(ctrl)
		generator := mock.NewMockThreadSafeGenerator(ctrl)
		for _, adaptationPeriod := range []time.Duration{0, -time.Second} {
			require.Panics(t, func() {
				mirrored.NewLatencyBasedReadBalancer(clock, generator, adaptationPeriod)
			})
		}
	})

	t.Run("Initial", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		rt.requireBackendAProbability(t, 0.5)
	})

	t.Run("BackendAFaster", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		rt.observe(time.Unix(1001, 0), time.Millisecond, 2*time.Millisecond)
		rt.requireBackendAProbability(t, 0.51)
	})

	t.Run("BackendBFaster", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		rt.observe(time.Unix(1001, 0), 2*time.Millisecond, time.Millisecond)
		rt.requireBackendAProbability(t, 0.49)
	})

	t.Run("EqualDurations", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		rt.observe(time.Unix(1001, 0), time.Millisecond, time.Millisecond)
		rt.requireBackendAProbability(t, 0.5)
	})

	t.Run("StepIsCapped", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		rt.observe(time.Unix(2000, 0), time.Millisecond, 2*time.Millisecond)
		rt.requireBackendAProbability(t, 0.6)
	})

	t.Run("OutOfOrderObservation", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		rt.observe(time.Unix(1005, 0), time.Millisecond, 2*time.Millisecond)
		rt.requireBackendAProbability(t, 0.55)
		rt.observe(time.Unix(1002, 0), time.Millisecond, 2*time.Millisecond)
		rt.requireBackendAProbability(t, 0.55)
		rt.observe(time.Unix(1006, 0), time.Millisecond, 2*time.Millisecond)
		rt.requireBackendAProbability(t, 0.56)
	})

	t.Run("OnlyBackendA", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		for i := range 6 {
			rt.observe(time.Unix(1010+10*int64(i), 0), time.Millisecond, 2*time.Millisecond)
		}
		rt.requireBackendAProbability(t, 1)
	})

	t.Run("OnlyBackendB", func(t *testing.T) {
		rt := newLatencyBasedReadBalancerTester(t)
		for i := range 6 {
			rt.observe(time.Unix(1010+10*int64(i), 0), 2*time.Millisecond, time.Millisecond)
		}
		rt.requireBackendAProbability(t, 0)
	})
}
