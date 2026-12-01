package starlark_test

import (
	"math"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/starlark"
	"github.com/stretchr/testify/require"
	go_starlark "go.starlark.net/starlark"
)

// testRoundTrip returns a subtest checking that a Go value remains
// unchanged after converting it to a Starlark value and back.
func testRoundTrip[T starlark.Convertible](want T) func(*testing.T) {
	return func(t *testing.T) {
		// Report panics as failures of this subtest, so that the
		// remaining subtests still run.
		require.NotPanics(t, func() {
			got, err := starlark.FromValue[T](starlark.IntoValue(want))
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestValueRoundTrip(t *testing.T) {
	t.Run("String", func(t *testing.T) {
		t.Run("Empty", testRoundTrip(""))
		t.Run("ASCII", testRoundTrip("hello"))
		t.Run("Unicode", testRoundTrip("héllo, 世界"))
	})

	t.Run("Int", func(t *testing.T) {
		t.Run("Zero", testRoundTrip(0))
		t.Run("Positive", testRoundTrip(5))
		t.Run("Negative", testRoundTrip(-10))
		t.Run("Min", testRoundTrip(math.MinInt32))
		t.Run("Max", testRoundTrip(math.MaxInt32))
	})

	t.Run("Int64", func(t *testing.T) {
		t.Run("Zero", testRoundTrip(int64(0)))
		t.Run("Min", testRoundTrip(int64(math.MinInt64)))
		t.Run("Max", testRoundTrip(int64(math.MaxInt64)))
	})

	t.Run("Float64", func(t *testing.T) {
		t.Run("Zero", testRoundTrip(0.0))
		t.Run("Fraction", testRoundTrip(-1.5))
		t.Run("Max", testRoundTrip(math.MaxFloat64))
		t.Run("Infinity", testRoundTrip(math.Inf(1)))
	})

	t.Run("Bool", func(t *testing.T) {
		t.Run("True", testRoundTrip(true))
		t.Run("False", testRoundTrip(false))
	})

	t.Run("StringSlice", func(t *testing.T) {
		t.Run("Empty", testRoundTrip([]string{}))
		t.Run("NonEmpty", testRoundTrip([]string{"a", "", "b"}))
	})

	t.Run("IntSlice", func(t *testing.T) {
		t.Run("Empty", testRoundTrip([]int{}))
		t.Run("NonEmpty", testRoundTrip([]int{1, 0, -1}))
	})

	t.Run("Int64Slice", func(t *testing.T) {
		t.Run("Empty", testRoundTrip([]int64{}))
		t.Run("NonEmpty", testRoundTrip([]int64{math.MinInt64, 0, math.MaxInt64}))
	})

	t.Run("Float64Slice", func(t *testing.T) {
		t.Run("Empty", testRoundTrip([]float64{}))
		t.Run("NonEmpty", testRoundTrip([]float64{1.5, 0, -1}))
	})

	t.Run("BoolSlice", func(t *testing.T) {
		t.Run("Empty", testRoundTrip([]bool{}))
		t.Run("NonEmpty", testRoundTrip([]bool{true, false, true}))
	})

	t.Run("StringMap", func(t *testing.T) {
		t.Run("Empty", testRoundTrip(map[string]string{}))
		t.Run("NonEmpty", testRoundTrip(map[string]string{"a": "x", "b": ""}))
	})

	t.Run("IntMap", func(t *testing.T) {
		t.Run("Empty", testRoundTrip(map[string]int{}))
		t.Run("NonEmpty", testRoundTrip(map[string]int{"a": 1, "b": -1}))
	})

	t.Run("Int64Map", func(t *testing.T) {
		t.Run("Empty", testRoundTrip(map[string]int64{}))
		t.Run("NonEmpty", testRoundTrip(map[string]int64{"min": math.MinInt64, "max": math.MaxInt64}))
	})

	t.Run("Float64Map", func(t *testing.T) {
		t.Run("Empty", testRoundTrip(map[string]float64{}))
		t.Run("NonEmpty", testRoundTrip(map[string]float64{"a": 1.5, "b": -1}))
	})

	t.Run("BoolMap", func(t *testing.T) {
		t.Run("Empty", testRoundTrip(map[string]bool{}))
		t.Run("NonEmpty", testRoundTrip(map[string]bool{"a": true, "b": false}))
	})
}

// testInverseRoundTrip returns a subtest checking that a Starlark value
// remains unchanged after converting it to a Go value of type T and
// back.
func testInverseRoundTrip[T starlark.Convertible](want go_starlark.Value) func(*testing.T) {
	return func(t *testing.T) {
		require.NotPanics(t, func() {
			goValue, err := starlark.FromValue[T](want)
			require.NoError(t, err)
			got := starlark.IntoValue(goValue)

			equal, err := go_starlark.Equal(want, got)
			require.NoError(t, err)
			require.True(t, equal, "Expected %s, got %s", want, got)
		})
	}
}

// newList returns a Starlark list holding the provided elements.
func newList(elements ...go_starlark.Value) *go_starlark.List {
	return go_starlark.NewList(elements)
}

// newDict returns a Starlark dict holding the provided entries.
func newDict(t *testing.T, entries map[string]go_starlark.Value) *go_starlark.Dict {
	t.Helper()
	dict := go_starlark.NewDict(len(entries))
	for k, v := range entries {
		require.NoError(t, dict.SetKey(go_starlark.String(k), v))
	}
	return dict
}

func TestValueInverseRoundTrip(t *testing.T) {
	var (
		emptyString = go_starlark.String("")
		hello       = go_starlark.String("hello")
		unicode     = go_starlark.String("héllo, 世界")

		zero     = go_starlark.MakeInt(0)
		negative = go_starlark.MakeInt(-10)
		minInt32 = go_starlark.MakeInt(math.MinInt32)
		maxInt32 = go_starlark.MakeInt(math.MaxInt32)
		minInt64 = go_starlark.MakeInt64(math.MinInt64)
		maxInt64 = go_starlark.MakeInt64(math.MaxInt64)

		fraction = go_starlark.Float(-1.5)
		whole    = go_starlark.Float(5)

		yes = go_starlark.True
		no  = go_starlark.False
	)

	t.Run("String", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[string](emptyString))
		t.Run("ASCII", testInverseRoundTrip[string](hello))
		t.Run("Unicode", testInverseRoundTrip[string](unicode))
	})

	t.Run("Int", func(t *testing.T) {
		t.Run("Zero", testInverseRoundTrip[int](zero))
		t.Run("Negative", testInverseRoundTrip[int](negative))
		t.Run("Min", testInverseRoundTrip[int](minInt32))
		t.Run("Max", testInverseRoundTrip[int](maxInt32))
	})

	t.Run("Int64", func(t *testing.T) {
		t.Run("Zero", testInverseRoundTrip[int64](zero))
		t.Run("Min", testInverseRoundTrip[int64](minInt64))
		t.Run("Max", testInverseRoundTrip[int64](maxInt64))
	})

	t.Run("Float64", func(t *testing.T) {
		t.Run("Fraction", testInverseRoundTrip[float64](fraction))
		t.Run("Whole", testInverseRoundTrip[float64](whole))
	})

	t.Run("Bool", func(t *testing.T) {
		t.Run("True", testInverseRoundTrip[bool](yes))
		t.Run("False", testInverseRoundTrip[bool](no))
	})

	t.Run("StringSlice", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[[]string](newList()))
		t.Run("NonEmpty", testInverseRoundTrip[[]string](newList(hello, emptyString, unicode)))
	})

	t.Run("IntSlice", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[[]int](newList()))
		t.Run("NonEmpty", testInverseRoundTrip[[]int](newList(maxInt32, zero, negative)))
	})

	t.Run("Int64Slice", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[[]int64](newList()))
		t.Run("NonEmpty", testInverseRoundTrip[[]int64](newList(minInt64, zero, maxInt64)))
	})

	t.Run("Float64Slice", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[[]float64](newList()))
		t.Run("NonEmpty", testInverseRoundTrip[[]float64](newList(fraction, whole)))
	})

	t.Run("BoolSlice", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[[]bool](newList()))
		t.Run("NonEmpty", testInverseRoundTrip[[]bool](newList(yes, no, yes)))
	})

	t.Run("StringMap", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[map[string]string](newDict(t, nil)))
		t.Run("NonEmpty", testInverseRoundTrip[map[string]string](newDict(t, map[string]go_starlark.Value{
			"a": hello,
			"b": emptyString,
		})))
	})

	t.Run("IntMap", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[map[string]int](newDict(t, nil)))
		t.Run("NonEmpty", testInverseRoundTrip[map[string]int](newDict(t, map[string]go_starlark.Value{
			"a": maxInt32,
			"b": negative,
		})))
	})

	t.Run("Int64Map", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[map[string]int64](newDict(t, nil)))
		t.Run("NonEmpty", testInverseRoundTrip[map[string]int64](newDict(t, map[string]go_starlark.Value{
			"min": minInt64,
			"max": maxInt64,
		})))
	})

	t.Run("Float64Map", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[map[string]float64](newDict(t, nil)))
		t.Run("NonEmpty", testInverseRoundTrip[map[string]float64](newDict(t, map[string]go_starlark.Value{
			"a": fraction,
			"b": whole,
		})))
	})

	t.Run("BoolMap", func(t *testing.T) {
		t.Run("Empty", testInverseRoundTrip[map[string]bool](newDict(t, nil)))
		t.Run("NonEmpty", testInverseRoundTrip[map[string]bool](newDict(t, map[string]go_starlark.Value{
			"a": yes,
			"b": no,
		})))
	})
}
