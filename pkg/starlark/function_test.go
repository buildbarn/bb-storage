package starlark_test

import (
	"testing"

	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/starlark"
	"github.com/buildbarn/bb-storage/pkg/starlark"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"
	go_starlark "go.starlark.net/starlark"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

const addScript = `
def add(a, b):
    return a + b
`

const factorialScript = `
def factorial(n):
    return 1 if n <= 1 else n * factorial(n - 1)
`

const sumScript = `
def sum(n):
    total = 0
    for i in range(n):
        total += i
    return total
`

func TestNewFunction(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		_, err := starlark.NewFunction("add", addScript, 0, false)
		require.NoError(t, err)
	})

	t.Run("SyntaxError", func(t *testing.T) {
		_, err := starlark.NewFunction("add", "def add(:", 0, false)
		testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Failed to load script: "), err)
	})

	t.Run("WrongName", func(t *testing.T) {
		_, err := starlark.NewFunction("subtract", addScript, 0, false)
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Invalid source code: function subtract not found at the top level"), err)
	})

	t.Run("NotAFunction", func(t *testing.T) {
		_, err := starlark.NewFunction("add", "add = 1", 0, false)
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Invalid source code: binding add is not a top-level function"), err)
	})

	t.Run("MultipleBindings", func(t *testing.T) {
		_, err := starlark.NewFunction("add", "x = 1\n"+addScript, 0, false)
		testutil.RequirePrefixedStatus(t, status.Error(codes.FailedPrecondition, "Invalid source code: Expected a single top-level function"), err)
	})
}

func TestFunctionCall(t *testing.T) {
	function, err := starlark.NewFunction("add", addScript, 0, false)
	require.NoError(t, err)

	t.Run("Int64", func(t *testing.T) {
		result, err := function.Call[int64, int64](2, 3)
		require.NoError(t, err)
		require.Equal(t, int64(5), result)
	})

	t.Run("String", func(t *testing.T) {
		result, err := function.Call[string, string]("foo", "bar")
		require.NoError(t, err)
		require.Equal(t, "foobar", result)
	})

	t.Run("Float64", func(t *testing.T) {
		result, err := function.Call[float64, float64](1.5, 2)
		require.NoError(t, err)
		require.Equal(t, 3.5, result)
	})

	t.Run("WrongResultType", func(t *testing.T) {
		_, err := function.Call[int64, string](2, 3)
		require.EqualError(t, err, "expected string, got int")
	})

	t.Run("WrongArgumentCount", func(t *testing.T) {
		_, err := function.Call[int64, int64](2)
		require.ErrorContains(t, err, "missing 1 argument")
	})
}

func TestFunctionRawCall(t *testing.T) {
	function, err := starlark.NewFunction("add", addScript, 0, false)
	require.NoError(t, err)

	t.Run("Success", func(t *testing.T) {
		result, err := function.RawCall(go_starlark.MakeInt(2), go_starlark.MakeInt(3))
		require.NoError(t, err)
		require.Equal(t, go_starlark.MakeInt(5), result)
	})

	t.Run("EvaluationError", func(t *testing.T) {
		_, err := function.RawCall(go_starlark.MakeInt(2), go_starlark.String("3"))
		require.ErrorContains(t, err, "unknown binary op: int + string")
	})
}

func TestFunctionRecursion(t *testing.T) {
	t.Run("Allowed", func(t *testing.T) {
		function, err := starlark.NewFunction("factorial", factorialScript, 0, true)
		require.NoError(t, err)

		result, err := function.Call[int64, int64](5)
		require.NoError(t, err)
		require.Equal(t, int64(120), result)
	})

	t.Run("Disallowed", func(t *testing.T) {
		function, err := starlark.NewFunction("factorial", factorialScript, 0, false)
		require.NoError(t, err)

		_, err = function.Call[int64, int64](5)
		require.ErrorContains(t, err, "called recursively")
	})
}

func TestFunctionMaxSteps(t *testing.T) {
	function, err := starlark.NewFunction("sum", sumScript, 1000, false)
	require.NoError(t, err)

	t.Run("WithinLimit", func(t *testing.T) {
		result, err := function.Call[int64, int64](10)
		require.NoError(t, err)
		require.Equal(t, int64(45), result)
	})

	t.Run("LimitExceeded", func(t *testing.T) {
		_, err := function.Call[int64, int64](1000)
		require.ErrorContains(t, err, "too many steps")
	})

	t.Run("LimitAppliesPerCall", func(t *testing.T) {
		// Steps must not accumulate across calls.
		for i := 0; i < 100; i++ {
			_, err := function.Call[int64, int64](10)
			require.NoError(t, err)
		}
	})
}

// newConfiguration parses a Function configuration in JSON form.
func newConfiguration(t *testing.T, json string) *pb.Function {
	t.Helper()
	var configuration pb.Function
	require.NoError(t, protojson.Unmarshal([]byte(json), &configuration))
	return &configuration
}

func TestFunctionMaxStepsWhileLoading(t *testing.T) {
	_, err := starlark.NewFunction("f", "def f(x=[i for i in range(1000)]):\n  return x", 100, false)
	testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Failed to load script: "), err)
	require.ErrorContains(t, err, "too many steps")
}

func TestNewFunctionFromConfiguration(t *testing.T) {
	t.Run("PassingTestVectors", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "add",
			"function": "def add(a, b):\n  return a + b",
			"testVectors": [
				{"args": [2, 3], "expectedOutput": 5},
				{"args": ["foo", "bar"], "expectedOutput": "foobar"},
				{"args": [[1], [2, 3]], "expectedOutput": [1, 2, 3]}
			]
		}`))
		require.NoError(t, err)
	})

	t.Run("PassingTestVectorsWithContainersAndBooleans", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "lookup",
			"function": "def lookup(d, k):\n  return d[k]",
			"testVectors": [
				{"args": [{"a": true, "b": false}, "a"], "expectedOutput": true},
				{"args": [{"a": {"b": [1]}}, "a"], "expectedOutput": {"b": [1]}}
			]
		}`))
		require.NoError(t, err)
	})

	t.Run("PassingTestVectorsWithNone", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "identity",
			"function": "def identity(x):\n  return x",
			"testVectors": [
				{"args": [null], "expectedOutput": null},
				{"args": [[null, 1]], "expectedOutput": [null, 1]},
				{"args": [{"a": null}], "expectedOutput": {"a": null}}
			]
		}`))
		require.NoError(t, err)
	})

	t.Run("FailingTestVectorWithNone", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "identity",
			"function": "def identity(x):\n  return x",
			"testVectors": [
				{"args": [0], "expectedOutput": null}
			]
		}`))
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Test vector 0: Expected output None, got 0"), err)
	})

	t.Run("MissingExpectedOutput", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "identity",
			"function": "def identity(x):\n  return x",
			"testVectors": [
				{"args": [null]}
			]
		}`))
		testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Test vector 0: Invalid expected output: "), err)
	})

	t.Run("FailingTestVector", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "add",
			"function": "def add(a, b):\n  return a + b",
			"testVectors": [
				{"args": [2, 3], "expectedOutput": 5},
				{"args": [2, 3], "expectedOutput": 6}
			]
		}`))
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Test vector 1: Expected output 6, got 5"), err)
	})

	t.Run("PassingTestVectorsWithFloats", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "half",
			"function": "def half(x):\n  return x / 2",
			"testVectors": [
				{"args": [3], "expectedOutput": 1.5},
				{"args": [2.5], "expectedOutput": 1.25},
				{"args": [10], "expectedOutput": 5}
			]
		}`))
		require.NoError(t, err)
	})

	t.Run("UnsupportedValue", func(t *testing.T) {
		_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, `{
			"name": "add",
			"function": "def add(a, b):\n  return a + b",
			"testVectors": [
				{"args": [9007199254740993, 3], "expectedOutput": 4}
			]
		}`))
		testutil.RequirePrefixedStatus(t, status.Error(codes.InvalidArgument, "Test vector 0: Invalid argument 0: "), err)
	})
}
