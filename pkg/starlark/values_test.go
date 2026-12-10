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

// newList returns a Starlark list holding the provided elements.
func newList(elements ...go_starlark.Value) *go_starlark.List {
	return go_starlark.NewList(elements)
}

// entries holds the contents of a Starlark dict with string keys.
type entries = map[string]go_starlark.Value

// newDict returns a Starlark dict holding the provided entries, inserted
// in sorted key order.
func newDict(starlarkEntries entries) *go_starlark.Dict {
	starlarkDict := go_starlark.NewDict(len(starlarkEntries))
	for _, goKey := range slices.Sorted(maps.Keys(starlarkEntries)) {
		// Setting a string key in a new dict cannot fail.
		if err := starlarkDict.SetKey(go_starlark.String(goKey), starlarkEntries[goKey]); err != nil {
			panic(err)
		}
	}
	return starlarkDict
}

// fromValue converts a Starlark value to a Go value of a fixed type.
type fromValue func(go_starlark.Value) (any, error)

// as returns a fromValue that converts to type T.
func as[T any]() fromValue {
	return func(starlarkValue go_starlark.Value) (any, error) {
		return converter.FromValue[T](starlarkValue)
	}
}

// valueCase is a Go value and a Starlark value that are known to be
// equal.
type valueCase struct {
	name          string
	goValue       any
	starlarkValue go_starlark.Value
	fromValue     fromValue
}

// pair creates a valueCase, taking the type to convert back to from the
// Go value.
func pair[T any](name string, goValue T, starlarkValue go_starlark.Value) valueCase {
	return valueCase{name, goValue, starlarkValue, as[T]()}
}

// Starlark values used by the tables below.
var (
	starlarkEmpty    = go_starlark.String("")
	starlarkHello    = go_starlark.String("hello")
	starlarkUnicode  = go_starlark.String("héllo, 世界")
	starlarkZero     = go_starlark.MakeInt(0)
	starlarkOne      = go_starlark.MakeInt(1)
	starlarkTwo      = go_starlark.MakeInt(2)
	starlarkNegative = go_starlark.MakeInt(-10)
	starlarkMinInt64 = go_starlark.MakeInt64(math.MinInt64)
	starlarkMaxInt64 = go_starlark.MakeInt64(math.MaxInt64)
	starlarkHalf     = go_starlark.Float(0.5)
	starlarkFive     = go_starlark.Float(5)
	starlarkYes      = go_starlark.True
	starlarkNo       = go_starlark.False
)

// valueCases holds Go and Starlark values that are known to be equal.
var valueCases = []valueCase{
	// Base types.
	pair("String/Empty", "", starlarkEmpty),
	pair("String/ASCII", "hello", starlarkHello),
	pair("String/Unicode", "héllo, 世界", starlarkUnicode),
	pair("Int64/Zero", int64(0), starlarkZero),
	pair("Int64/Positive", int64(1), starlarkOne),
	pair("Int64/Negative", int64(-10), starlarkNegative),
	pair("Int64/Min", int64(math.MinInt64), starlarkMinInt64),
	pair("Int64/Max", int64(math.MaxInt64), starlarkMaxInt64),
	pair("Float64/Zero", 0.0, go_starlark.Float(0)),
	pair("Float64/Fraction", 0.5, starlarkHalf),
	pair("Float64/Negative", -1.5, go_starlark.Float(-1.5)),
	pair("Float64/Whole", 5.0, starlarkFive),
	pair("Float64/Max", math.MaxFloat64, go_starlark.Float(math.MaxFloat64)),
	pair("Float64/Infinity", math.Inf(1), go_starlark.Float(math.Inf(1))),
	pair("Bool/True", true, starlarkYes),
	pair("Bool/False", false, starlarkNo),

	pair("Int/Zero", 0, starlarkZero),
	pair("Int/Negative", -10, starlarkNegative),
	pair("Int/Min32", math.MinInt32, go_starlark.MakeInt(math.MinInt32)),
	pair("Int/Max32", math.MaxInt32, go_starlark.MakeInt(math.MaxInt32)),

	// Slices of base types.
	pair("StringSlice/Empty", []string{}, newList()),
	pair("StringSlice/NonEmpty", []string{"hello", ""}, newList(starlarkHello, starlarkEmpty)),
	pair("Int64Slice/Empty", []int64{}, newList()),
	pair("Int64Slice/NonEmpty", []int64{math.MinInt64, 0, math.MaxInt64}, newList(starlarkMinInt64, starlarkZero, starlarkMaxInt64)),
	pair("Float64Slice/Empty", []float64{}, newList()),
	pair("Float64Slice/NonEmpty", []float64{0.5, 5}, newList(starlarkHalf, starlarkFive)),
	pair("BoolSlice/Empty", []bool{}, newList()),
	pair("BoolSlice/NonEmpty", []bool{true, false, true}, newList(starlarkYes, starlarkNo, starlarkYes)),

	pair("IntSlice/Empty", []int{}, newList()),
	pair("IntSlice/NonEmpty", []int{1, 2}, newList(starlarkOne, starlarkTwo)),

	// Maps of base types.
	pair("StringMap/Empty", map[string]string{}, newDict(nil)),
	pair("StringMap/NonEmpty",
		map[string]string{"a": "hello", "b": ""},
		newDict(entries{"a": starlarkHello, "b": starlarkEmpty})),
	pair("Int64Map/Empty", map[string]int64{}, newDict(nil)),
	pair("Int64Map/NonEmpty",
		map[string]int64{"min": math.MinInt64, "max": math.MaxInt64},
		newDict(entries{"min": starlarkMinInt64, "max": starlarkMaxInt64})),
	pair("Float64Map/Empty", map[string]float64{}, newDict(nil)),
	pair("Float64Map/NonEmpty",
		map[string]float64{"a": 0.5, "b": 5},
		newDict(entries{"a": starlarkHalf, "b": starlarkFive})),
	pair("BoolMap/Empty", map[string]bool{}, newDict(nil)),
	pair("BoolMap/NonEmpty",
		map[string]bool{"a": true, "b": false},
		newDict(entries{"a": starlarkYes, "b": starlarkNo})),

	pair("IntMap/Empty", map[string]int{}, newDict(nil)),
	pair("IntMap/NonEmpty",
		map[string]int{"a": 1, "b": 2},
		newDict(entries{"a": starlarkOne, "b": starlarkTwo})),

	// Deeper nesting.
	pair("NestedInt",
		[]map[string][]int{{"a": {1, 2}}},
		newList(newDict(entries{"a": newList(starlarkOne, starlarkTwo)}))),
	pair("SliceOfSlices",
		[][]int64{{1}, {}, {1, 2}},
		newList(newList(starlarkOne), newList(), newList(starlarkOne, starlarkTwo))),
	pair("SliceOfMaps",
		[]map[string]bool{{"a": true}, {}},
		newList(newDict(entries{"a": starlarkYes}), newDict(nil))),
	pair("MapOfSlices",
		map[string][]float64{"a": {5}, "b": {}},
		newDict(entries{"a": newList(starlarkFive), "b": newList()})),
	pair("MapOfMaps",
		map[string]map[string]string{"a": {"b": "hello"}},
		newDict(entries{"a": newDict(entries{"b": starlarkHello})})),
	pair("Interleaved",
		map[string][]map[string][]float64{"a": {{"b": {0.5, 5}}, {}}, "c": {}},
		newDict(entries{
			"a": newList(newDict(entries{"b": newList(starlarkHalf, starlarkFive)}), newDict(nil)),
			"c": newList(),
		})),
	pair("Depth5",
		[][][][][]string{{{{{"hello"}}}}},
		newList(newList(newList(newList(newList(starlarkHello)))))),
	pair("Depth8",
		[]map[string][]map[string][]map[string][]map[string]bool{
			{"a": {{"b": {{"c": {{"d": true}}}}}}},
		},
		newList(newDict(entries{"a": newList(newDict(entries{
			"b": newList(newDict(entries{"c": newList(newDict(entries{"d": starlarkYes}))})),
		}))}))),
}

// TestValueConversion checks that each pair in valueCases is converted
// into each other, in both directions, and that both values survive a
// round trip.
func TestValueConversion(t *testing.T) {
	for _, c := range valueCases {
		t.Run(c.name, func(t *testing.T) {
			t.Run("IntoValue", func(t *testing.T) {
				starlarkResult, err := converter.IntoValue(c.goValue)
				require.NoError(t, err)
				equal, err := go_starlark.Equal(c.starlarkValue, starlarkResult)
				require.NoError(t, err)
				require.True(t, equal, "Expected %s, got %s", c.starlarkValue, starlarkResult)
				// Starlark considers 5 and 5.0 to be equal, so
				// also compare the representations.
				require.Equal(t, c.starlarkValue.String(), starlarkResult.String())
			})
			t.Run("FromValue", func(t *testing.T) {
				goResult, err := c.fromValue(c.starlarkValue)
				require.NoError(t, err)
				require.Equal(t, c.goValue, goResult)
			})
			t.Run("RoundTrip", func(t *testing.T) {
				starlarkResult, err := converter.IntoValue(c.goValue)
				require.NoError(t, err)
				goResult, err := c.fromValue(starlarkResult)
				require.NoError(t, err)
				require.Equal(t, c.goValue, goResult)
			})
			t.Run("InverseRoundTrip", func(t *testing.T) {
				goResult, err := c.fromValue(c.starlarkValue)
				require.NoError(t, err)
				starlarkResult, err := converter.IntoValue(goResult)
				require.NoError(t, err)
				equal, err := go_starlark.Equal(c.starlarkValue, starlarkResult)
				require.NoError(t, err)
				require.True(t, equal, "Expected %s, got %s", c.starlarkValue, starlarkResult)
				require.Equal(t, c.starlarkValue.String(), starlarkResult.String())
			})
		})
	}
}

// intoValueOutputCases holds conversions that don't hold in the reverse
// direction, or that depend on the order of dict keys.
var intoValueOutputCases = []struct {
	name         string
	goValue      any
	wantStarlark string
}{
	{"SortedKeys", map[string]int64{"c": 3, "a": 1, "b": 2}, `{"a": 1, "b": 2, "c": 3}`},
	{"NestedSortedKeys", map[string][]int64{"c": {3}, "a": {1}, "b": {2}}, `{"a": [1], "b": [2], "c": [3]}`},
	{"NilSlice", []bool(nil), `[]`},
	{"NilMap", map[string]bool(nil), `{}`},
}

func TestIntoValueOutput(t *testing.T) {
	for _, c := range intoValueOutputCases {
		t.Run(c.name, func(t *testing.T) {
			starlarkResult, err := converter.IntoValue(c.goValue)
			require.NoError(t, err)
			require.Equal(t, c.wantStarlark, starlarkResult.String())
		})
	}
}

// named is a type that is not supported, even though its underlying type
// is.
type named string

// intoValueErrorCases holds Go values that cannot be converted.
var intoValueErrorCases = []struct {
	name    string
	goValue any
	wantErr string
}{
	{"Nil", nil, "unsupported value nil"},
	{"Int32", int32(1), "unsupported type int32"},
	{"Int32Slice", []int32{1}, "unsupported type int32"},
	{"NonStringKey", map[int]string{}, "unsupported type map[int]string"},
	{"InterfaceSlice", []any{}, "unsupported type interface {}"},
	{"NamedType", named("x"), "unsupported type starlark_test.named"},
}

func TestIntoValueErrors(t *testing.T) {
	for _, c := range intoValueErrorCases {
		t.Run(c.name, func(t *testing.T) {
			_, err := converter.IntoValue(c.goValue)
			require.EqualError(t, err, c.wantErr)
		})
	}
}

// newIntKeyDict returns a Starlark dict with a key that is not a string.
func newIntKeyDict() *go_starlark.Dict {
	starlarkDict := go_starlark.NewDict(1)
	// Setting an int key in a new dict cannot fail.
	if err := starlarkDict.SetKey(starlarkOne, starlarkOne); err != nil {
		panic(err)
	}
	return starlarkDict
}

// fromValueErrorCases holds Starlark values that cannot be converted to
// the given Go type.
var fromValueErrorCases = []struct {
	name          string
	fromValue     fromValue
	starlarkValue go_starlark.Value
	wantErr       string
}{
	{"NotAnInt", as[int64](), go_starlark.String("x"), "expected int, got string"},
	{"NotAList", as[[][]int64](), newList(starlarkOne), "expected list, got int"},
	{"NotADict", as[map[string][]int64](), newList(), "expected dict, got list"},
	{"NonStringKey", as[map[string]int64](), newIntKeyDict(), "expected string key, got int"},
	{"UnsupportedInt32", as[int32](), starlarkOne, "unsupported type int32"},
	{"IntAboveRange", as[int](), go_starlark.MakeInt64(math.MaxInt32 + 1), "Int value is out of int range"},
	{"IntBelowRange", as[int](), go_starlark.MakeInt64(math.MinInt32 - 1), "Int value is out of int range"},
	{"IntSliceOutOfRange", as[[]int](), newList(starlarkMaxInt64), "Int value is out of int range"},
	{"NestedIntOutOfRange", as[[][]int](), newList(newList(starlarkMaxInt64)), "Int value is out of int range"},
	{"UnsupportedKey", as[[]map[int]string](), newList(), "unsupported type map[int]string"},
	{"UnsupportedElement", as[[]any](), newList(), "unsupported type interface {}"},
	{"UnsupportedNamedType", as[[]named](), newList(), "unsupported type starlark_test.named"},
}

func TestFromValueErrors(t *testing.T) {
	for _, c := range fromValueErrorCases {
		t.Run(c.name, func(t *testing.T) {
			_, err := c.fromValue(c.starlarkValue)
			require.EqualError(t, err, c.wantErr)
		})
	}
}

var goBenchSizes = []int{10, 100}

func newBenchSlice(n int) []int64 {
	goSlice := make([]int64, n)
	for i := range goSlice {
		goSlice[i] = int64(i)
	}
	return goSlice
}

func newBenchMap(n int) map[string]string {
	goMap := make(map[string]string, n)
	for i := range n {
		goMap[fmt.Sprintf("key%04d", i)] = fmt.Sprintf("value%d", i)
	}
	return goMap
}

func BenchmarkIntoValue(b *testing.B) {
	for _, n := range goBenchSizes {
		benchmarkIntoValue(b, fmt.Sprintf("Int64Slice/%d", n), newBenchSlice(n))
		benchmarkIntoValue(b, fmt.Sprintf("StringMap/%d", n), newBenchMap(n))
	}
}

func BenchmarkFromValue(b *testing.B) {
	for _, n := range goBenchSizes {
		benchmarkFromValue(b, fmt.Sprintf("Int64Slice/%d", n), newBenchSlice(n))
		benchmarkFromValue(b, fmt.Sprintf("StringMap/%d", n), newBenchMap(n))
	}
}

func benchmarkIntoValue[T any](b *testing.B, name string, goValue T) {
	b.Run(name, func(b *testing.B) {
		for range b.N {
			_, _ = converter.IntoValue(goValue)
		}
	})
}

func benchmarkFromValue[T any](b *testing.B, name string, goValue T) {
	starlarkValue, err := converter.IntoValue(goValue)
	require.NoError(b, err)
	b.Run(name, func(b *testing.B) {
		for range b.N {
			_, _ = converter.FromValue[T](starlarkValue)
		}
	})
}

// repeatSlice returns a slice holding n copies of goValue.
func repeatSlice[T any](n int, goValue T) []T {
	goSlice := make([]T, n)
	for i := range goSlice {
		goSlice[i] = goValue
	}
	return goSlice
}

// repeatMap returns a map holding n copies of goValue.
func repeatMap[T any](n int, goValue T) map[string]T {
	goMap := make(map[string]T, n)
	for i := range n {
		goMap[fmt.Sprintf("key%04d", i)] = goValue
	}
	return goMap
}

func benchmarkNested[T any](b *testing.B, name string, goValue T) {
	benchmarkIntoValue(b, "IntoValue/"+name, goValue)
	benchmarkFromValue(b, "FromValue/"+name, goValue)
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
