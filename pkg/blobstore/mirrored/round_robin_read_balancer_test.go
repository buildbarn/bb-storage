package mirrored_test

import (
	"context"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/mirrored"
	"github.com/stretchr/testify/require"
)

func TestRoundRobinReadBalancer(t *testing.T) {
	a, b := mirrored.BackendA, mirrored.BackendB
	readBalancer := mirrored.NewRoundRobinReadBalancer()

	actual := make([]mirrored.Backend, 0, 6)
	for range 6 {
		actual = append(actual, readBalancer.ChooseBackend(context.Background()))
	}
	require.Equal(t, []mirrored.Backend{a, b, a, b, a, b}, actual)
}
