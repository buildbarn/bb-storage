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

func TestRoundRobinReadBalancingStrategy(t *testing.T) {
	a, b := mirrored.BackendA, mirrored.BackendB
	strategy := mirrored.NewRoundRobinReadBalancingStrategy()
	_, isObserver := strategy.(mirrored.FindMissingObserver)
	require.False(t, isObserver)

	actual := make([]mirrored.Backend, 0, 6)
	for range 6 {
		actual = append(actual, strategy.ChooseBackend(context.Background()))
	}
	require.Equal(t, []mirrored.Backend{a, b, a, b, a, b}, actual)
}

func TestLatencyBasedReadBalancingStrategy(t *testing.T) {
	ctrl := gomock.NewController(t)

	clock := mock.NewMockClock(ctrl)
	generator := mock.NewMockThreadSafeGenerator(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	strategy := mirrored.NewLatencyBasedReadBalancingStrategy(clock, generator, 100*time.Second)
	observer, isObserver := strategy.(mirrored.FindMissingObserver)
	require.True(t, isObserver)

	requireBackendAProbability := func(t *testing.T, probability float64) {
		if probability > 0 {
			generator.EXPECT().Float64().Return(probability - 1e-9)
			require.Equal(t, mirrored.BackendA, strategy.ChooseBackend(context.Background()))
		}
		if probability < 1 {
			generator.EXPECT().Float64().Return(probability + 1e-9)
			require.Equal(t, mirrored.BackendB, strategy.ChooseBackend(context.Background()))
		}
	}
	observe := func(now time.Time, backendA, backendB time.Duration) {
		clock.EXPECT().Now().Return(now)
		observer.ObserveFindMissing(backendA, backendB)
	}

	t.Run("Initial", func(t *testing.T) {
		requireBackendAProbability(t, 0.5)
	})

	t.Run("BackendAFaster", func(t *testing.T) {
		observe(time.Unix(1001, 0), time.Millisecond, 2*time.Millisecond)
		requireBackendAProbability(t, 0.51)
	})

	t.Run("EqualDurations", func(t *testing.T) {
		observe(time.Unix(1003, 0), time.Millisecond, time.Millisecond)
		requireBackendAProbability(t, 0.51)
	})

	t.Run("BackendBFaster", func(t *testing.T) {
		observe(time.Unix(1005, 0), 2*time.Millisecond, time.Millisecond)
		requireBackendAProbability(t, 0.49)
	})

	t.Run("StepIsCapped", func(t *testing.T) {
		observe(time.Unix(2000, 0), time.Millisecond, 2*time.Millisecond)
		requireBackendAProbability(t, 0.59)
	})

	t.Run("ClockMovesBackwards", func(t *testing.T) {
		observe(time.Unix(1500, 0), time.Millisecond, 2*time.Millisecond)
		requireBackendAProbability(t, 0.59)
	})

	t.Run("OnlyBackendA", func(t *testing.T) {
		for i := range 5 {
			observe(time.Unix(1510+10*int64(i), 0), time.Millisecond, 2*time.Millisecond)
		}
		requireBackendAProbability(t, 1)
	})

	t.Run("OnlyBackendB", func(t *testing.T) {
		for i := range 11 {
			observe(time.Unix(1600+10*int64(i), 0), 2*time.Millisecond, time.Millisecond)
		}
		requireBackendAProbability(t, 0)
	})
}
