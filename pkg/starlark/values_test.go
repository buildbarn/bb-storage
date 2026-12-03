package starlark_test

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/starlark"
	"github.com/stretchr/testify/require"
	go_starlark "go.starlark.net/starlark"
)

// converter is shared by all tests and benchmarks, so that benchmarks
// measure the cost with conversion functions already cached.
var converter = starlark.NewConverter()

// testRoundTrip returns a subtest checking that a Go value remains
// unchanged after converting it to a Starlark value and back.
func testRoundTrip[T any](want T) func(*testing.T) {
	return func(t *testing.T) {
		// Report panics as failures of this subtest, so that the
		// remaining subtests still run.
		require.NotPanics(t, func() {
			value, err := converter.IntoValue(want)
			require.NoError(t, err)
			got, err := converter.FromValue[T](value)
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

	t.Run("Int64", func(t *testing.T) {
		t.Run("Zero", testRoundTrip(int64(0)))
		t.Run("Positive", testRoundTrip(int64(5)))
		t.Run("Negative", testRoundTrip(int64(-10)))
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

	t.Run("Deep", func(t *testing.T) {
		t.Run("SliceOfSlice", testRoundTrip([][]int64{{1}, {}, {2, 3}}))
		t.Run("Depth5", testRoundTrip([][][][][]string{{{{{"x"}}}}}))
		t.Run("Interleaved", testRoundTrip(
			map[string][]map[string][]float64{
				"a": {{"x": {1.5, 2}}, {}},
				"b": {},
			}))
		t.Run("Depth8", testRoundTrip(
			[]map[string][]map[string][]map[string][]map[string]bool{
				{"k": {{"j": {{"i": {{"h": true}}}}}}},
			}))
	})
}

// testInverseRoundTrip returns a subtest checking that a Starlark value
// remains unchanged after converting it to a Go value of type T and
// back.
func testInverseRoundTrip[T any](want go_starlark.Value) func(*testing.T) {
	return func(t *testing.T) {
		require.NotPanics(t, func() {
			goValue, err := converter.FromValue[T](want)
			require.NoError(t, err)
			got, err := converter.IntoValue(goValue)
			require.NoError(t, err)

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

// newDict returns a Starlark dict holding the provided entries, inserted
// in sorted key order.
func newDict(t *testing.T, entries map[string]go_starlark.Value) *go_starlark.Dict {
	t.Helper()
	dict := go_starlark.NewDict(len(entries))
	for _, k := range slices.Sorted(maps.Keys(entries)) {
		require.NoError(t, dict.SetKey(go_starlark.String(k), entries[k]))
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

	t.Run("Int64", func(t *testing.T) {
		t.Run("Zero", testInverseRoundTrip[int64](zero))
		t.Run("Negative", testInverseRoundTrip[int64](negative))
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

// testEquivalent returns a subtest checking that a Go value and a
// Starlark value that are known to be equal are converted into each
// other.
func testEquivalent[T any](goValue T, starlarkValue go_starlark.Value) func(*testing.T) {
	return func(t *testing.T) {
		t.Run("IntoValue", func(t *testing.T) {
			got, err := converter.IntoValue(goValue)
			require.NoError(t, err)
			equal, err := go_starlark.Equal(starlarkValue, got)
			require.NoError(t, err)
			require.True(t, equal, "Expected %s, got %s", starlarkValue, got)
			// Starlark considers 5 and 5.0 to be equal, so also
			// compare the representations.
			require.Equal(t, starlarkValue.String(), got.String())
		})
		t.Run("FromValue", func(t *testing.T) {
			got, err := converter.FromValue[T](starlarkValue)
			require.NoError(t, err)
			require.Equal(t, goValue, got)
		})
	}
}

func TestValueEquivalence(t *testing.T) {
	var (
		a    = go_starlark.String("a")
		b    = go_starlark.String("b")
		one  = go_starlark.MakeInt(1)
		two  = go_starlark.MakeInt(2)
		half = go_starlark.Float(0.5)
		five = go_starlark.Float(5)
		yes  = go_starlark.True
		no   = go_starlark.False
	)
	dict := func(entries map[string]go_starlark.Value) *go_starlark.Dict {
		return newDict(t, entries)
	}

	t.Run("String", testEquivalent("a", a))
	t.Run("Int64", testEquivalent(int64(1), one))
	t.Run("Int64Min", testEquivalent(int64(math.MinInt64), go_starlark.MakeInt64(math.MinInt64)))
	t.Run("Float64", testEquivalent(0.5, half))
	t.Run("WholeFloat64", testEquivalent(5.0, five))
	t.Run("Bool", testEquivalent(true, yes))

	t.Run("StringSlice", testEquivalent([]string{"a", "b"}, newList(a, b)))
	t.Run("Int64Slice", testEquivalent([]int64{1, 2}, newList(one, two)))
	t.Run("Float64Slice", testEquivalent([]float64{0.5, 5}, newList(half, five)))
	t.Run("BoolSlice", testEquivalent([]bool{true, false}, newList(yes, no)))
	t.Run("EmptySlice", testEquivalent([]int64{}, newList()))

	t.Run("StringMap", testEquivalent(
		map[string]string{"x": "a", "y": "b"},
		dict(map[string]go_starlark.Value{"x": a, "y": b})))
	t.Run("Int64Map", testEquivalent(
		map[string]int64{"x": 1, "y": 2},
		dict(map[string]go_starlark.Value{"x": one, "y": two})))
	t.Run("Float64Map", testEquivalent(
		map[string]float64{"x": 0.5, "y": 5},
		dict(map[string]go_starlark.Value{"x": half, "y": five})))
	t.Run("BoolMap", testEquivalent(
		map[string]bool{"x": true, "y": false},
		dict(map[string]go_starlark.Value{"x": yes, "y": no})))
	t.Run("EmptyMap", testEquivalent(map[string]int64{}, dict(nil)))

	t.Run("SliceOfSlices", testEquivalent(
		[][]int64{{1}, {}, {1, 2}},
		newList(newList(one), newList(), newList(one, two))))
	t.Run("SliceOfMaps", testEquivalent(
		[]map[string]bool{{"x": true}, {}},
		newList(dict(map[string]go_starlark.Value{"x": yes}), dict(nil))))
	t.Run("MapOfSlices", testEquivalent(
		map[string][]float64{"x": {5}, "y": {}},
		dict(map[string]go_starlark.Value{"x": newList(five), "y": newList()})))
	t.Run("MapOfMaps", testEquivalent(
		map[string]map[string]string{"x": {"y": "a"}},
		dict(map[string]go_starlark.Value{
			"x": dict(map[string]go_starlark.Value{"y": a}),
		})))
	t.Run("Depth3", testEquivalent(
		[]map[string][]int64{{"x": {1, 2}}},
		newList(dict(map[string]go_starlark.Value{"x": newList(one, two)}))))
}

func TestIntoValueOutput(t *testing.T) {
	check := func(t *testing.T, want string, got go_starlark.Value, err error) {
		t.Helper()
		require.NoError(t, err)
		require.Equal(t, want, got.String())
	}
	t.Run("SortedKeys", func(t *testing.T) {
		got, err := converter.IntoValue(map[string]int64{"c": 3, "a": 1, "b": 2})
		check(t, `{"a": 1, "b": 2, "c": 3}`, got, err)
	})
	t.Run("NestedSortedKeys", func(t *testing.T) {
		got, err := converter.IntoValue(map[string][]int64{"c": {3}, "a": {1}, "b": {2}})
		check(t, `{"a": [1], "b": [2], "c": [3]}`, got, err)
	})
	t.Run("NilSlice", func(t *testing.T) {
		got, err := converter.IntoValue([]bool(nil))
		check(t, `[]`, got, err)
	})
	t.Run("DynamicType", func(t *testing.T) {
		var v any = int64(1)
		got, err := converter.IntoValue(v)
		check(t, `1`, got, err)
	})
	t.Run("Nil", func(t *testing.T) {
		_, err := converter.IntoValue(nil)
		require.EqualError(t, err, "unsupported value nil")
	})
}

func TestValueErrors(t *testing.T) {
	t.Run("WrongKind", func(t *testing.T) {
		_, err := converter.FromValue[[][]int64](newList(go_starlark.MakeInt(1)))
		require.EqualError(t, err, "expected list, got int")
		_, err = converter.FromValue[map[string][]int64](newList())
		require.EqualError(t, err, "expected dict, got list")
		_, err = converter.FromValue[int64](go_starlark.String("x"))
		require.EqualError(t, err, "expected int, got string")
	})
	t.Run("NonStringKey", func(t *testing.T) {
		d := go_starlark.NewDict(1)
		require.NoError(t, d.SetKey(go_starlark.MakeInt(1), go_starlark.MakeInt(1)))
		_, err := converter.FromValue[map[string]int64](d)
		require.EqualError(t, err, "expected string key, got int")
	})
	t.Run("UnsupportedTypes", func(t *testing.T) {
		_, err := converter.FromValue[int](go_starlark.MakeInt(1))
		require.Error(t, err)
		_, err = converter.FromValue[[]map[int]string](newList())
		require.Error(t, err)
		_, err = converter.FromValue[[]any](newList())
		require.Error(t, err)
		type named string
		_, err = converter.FromValue[[]named](newList())
		require.Error(t, err)
	})
	t.Run("IntoUnsupportedTypes", func(t *testing.T) {
		_, err := converter.IntoValue(1)
		require.EqualError(t, err, "unsupported type int")
		_, err = converter.IntoValue([]int{1})
		require.EqualError(t, err, "unsupported type int")
		_, err = converter.IntoValue(map[int]string{})
		require.EqualError(t, err, "unsupported type map[int]string")
		_, err = converter.IntoValue([]any{})
		require.EqualError(t, err, "unsupported type interface {}")
		type named string
		_, err = converter.IntoValue(named("x"))
		require.Error(t, err)
	})
}

var benchSizes = []int{10, 100}

func newBenchSlice(n int) []int64 {
	s := make([]int64, n)
	for i := range s {
		s[i] = int64(i)
	}
	return s
}

func newBenchMap(n int) map[string]string {
	m := make(map[string]string, n)
	for i := range n {
		m[fmt.Sprintf("key%04d", i)] = fmt.Sprintf("value%d", i)
	}
	return m
}

func BenchmarkIntoValue(b *testing.B) {
	for _, n := range benchSizes {
		benchmarkIntoValue(b, fmt.Sprintf("Int64Slice/%d", n), newBenchSlice(n))
		benchmarkIntoValue(b, fmt.Sprintf("StringMap/%d", n), newBenchMap(n))
	}
}

func BenchmarkFromValue(b *testing.B) {
	for _, n := range benchSizes {
		benchmarkFromValue(b, fmt.Sprintf("Int64Slice/%d", n), newBenchSlice(n))
		benchmarkFromValue(b, fmt.Sprintf("StringMap/%d", n), newBenchMap(n))
	}
}

func benchmarkIntoValue[T any](b *testing.B, name string, v T) {
	b.Run(name, func(b *testing.B) {
		for range b.N {
			_, _ = converter.IntoValue(v)
		}
	})
}

func benchmarkFromValue[T any](b *testing.B, name string, v T) {
	value, err := converter.IntoValue(v)
	require.NoError(b, err)
	b.Run(name, func(b *testing.B) {
		for range b.N {
			_, _ = converter.FromValue[T](value)
		}
	})
}

// repeatSlice returns a slice holding n copies of v.
func repeatSlice[T any](n int, v T) []T {
	s := make([]T, n)
	for i := range s {
		s[i] = v
	}
	return s
}

// repeatMap returns a map holding n copies of v.
func repeatMap[T any](n int, v T) map[string]T {
	m := make(map[string]T, n)
	for i := range n {
		m[fmt.Sprintf("key%04d", i)] = v
	}
	return m
}

func benchmarkNested[T any](b *testing.B, name string, v T) {
	benchmarkIntoValue(b, "IntoValue/"+name, v)
	benchmarkFromValue(b, "FromValue/"+name, v)
}

// BenchmarkNestedDepth measures the effect of nesting depth. All inputs
// hold 100 base values in total; only their arrangement differs.
func BenchmarkNestedDepth(b *testing.B) {
	benchmarkNested(b, "Slice/Depth1", newBenchSlice(100))
	benchmarkNested(b, "Slice/Depth2", repeatSlice(10, newBenchSlice(10)))
	benchmarkNested(b, "Slice/Depth3", repeatSlice(5, repeatSlice(4, newBenchSlice(5))))
	benchmarkNested(b, "Map/Depth1", newBenchMap(100))
	benchmarkNested(b, "Map/Depth2", repeatMap(10, newBenchMap(10)))
	benchmarkNested(b, "Map/Depth3", repeatMap(5, repeatMap(4, newBenchMap(5))))
}
