package mirrored_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/mirrored"
	"github.com/stretchr/testify/require"
)

func TestWeightedReadBalancingStrategy(t *testing.T) {
	a, b := mirrored.BackendA, mirrored.BackendB

	for name, tc := range map[string]struct {
		backendAWeight uint32
		backendBWeight uint32
		expected       []mirrored.Backend
	}{
		"Equal":        {1, 1, []mirrored.Backend{a, b, a, b, a, b}},
		"OnlyA":        {1, 0, []mirrored.Backend{a, a, a, a}},
		"OnlyB":        {0, 1, []mirrored.Backend{b, b, b, b}},
		"Uneven":       {3, 1, []mirrored.Backend{a, a, a, b, a, a, a, b}},
		"LargeWeights": {100, 0, []mirrored.Backend{a, a, a}},
	} {
		t.Run(name, func(t *testing.T) {
			strategy := mirrored.NewWeightedReadBalancingStrategy(tc.backendAWeight, tc.backendBWeight)
			actual := make([]mirrored.Backend, 0, len(tc.expected))
			for range tc.expected {
				actual = append(actual, strategy.ChooseBackend())
			}
			require.Equal(t, tc.expected, actual)
		})
	}
}
