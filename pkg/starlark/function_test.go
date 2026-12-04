package starlark_test

import (
	"math"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/starlark"
	"github.com/buildbarn/bb-storage/pkg/starlark"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"
	go_starlark "go.starlark.net/starlark"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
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

const identityScript = `
def identity(x):
    return x
`

const typeScript = `
def type_of(x):
    return type(x)
`

const lookupScript = `
def lookup(d, k):
    return d[k]
`

// newMixedList returns a list holding elements of different types.
func newMixedList() *go_starlark.List {
	return newList(go_starlark.MakeInt(1), go_starlark.String("a"), go_starlark.None, go_starlark.True)
}

// newMixedDict returns a dict with keys and values of different types.
func newMixedDict() *go_starlark.Dict {
	starlarkDict := go_starlark.NewDict(3)
	for _, starlarkEntry := range []go_starlark.Tuple{
		{go_starlark.String("a"), go_starlark.MakeInt(1)},
		{go_starlark.MakeInt(2), newList(go_starlark.None)},
		{go_starlark.Tuple{go_starlark.True, go_starlark.Float(0.5)}, go_starlark.None},
	} {
		// Setting a hashable key in a new dict cannot fail.
		if err := starlarkDict.SetKey(starlarkEntry[0], starlarkEntry[1]); err != nil {
			panic(err)
		}
	}
	return starlarkDict
}

// newSet returns a set holding the provided hashable elements.
func newSet(starlarkElements ...go_starlark.Value) *go_starlark.Set {
	starlarkSet := go_starlark.NewSet(len(starlarkElements))
	for _, starlarkElement := range starlarkElements {
		if err := starlarkSet.Insert(starlarkElement); err != nil {
			panic(err)
		}
	}
	return starlarkSet
}

// requireStatus checks the error returned when creating a Function. A
// nil wantErr means that no error is expected. If wantPrefix is set, the
// message of wantErr only needs to be a prefix of the actual one.
func requireStatus(t *testing.T, wantErr error, wantPrefix bool, err error) {
	t.Helper()
	switch {
	case wantErr == nil:
		require.NoError(t, err)
	case wantPrefix:
		testutil.RequirePrefixedStatus(t, wantErr, err)
	default:
		testutil.RequireEqualStatus(t, wantErr, err)
	}
}

// newFunctionCases holds scripts passed to NewFunction().
var newFunctionCases = []struct {
	name            string
	functionName    string
	script          string
	maxSteps        uint64
	wantErr         error
	wantPrefix      bool
	wantErrContains string
}{
	{
		name:         "Success",
		functionName: "add",
		script:       addScript,
	},
	{
		name:         "SyntaxError",
		functionName: "add",
		script:       "def add(:",
		wantErr:      status.Error(codes.InvalidArgument, "Failed to load script: "),
		wantPrefix:   true,
	},
	{
		name:         "WrongName",
		functionName: "subtract",
		script:       addScript,
		wantErr:      status.Error(codes.FailedPrecondition, "Invalid source code: function subtract not found at the top level"),
	},
	{
		name:         "NotAFunction",
		functionName: "add",
		script:       "add = 1",
		wantErr:      status.Error(codes.FailedPrecondition, "Invalid source code: binding add is not a top-level function"),
	},
	{
		name:         "MultipleBindings",
		functionName: "add",
		script:       "x = 1\n" + addScript,
		wantErr:      status.Error(codes.FailedPrecondition, "Invalid source code: Expected a single top-level function"),
		wantPrefix:   true,
	},
	{
		name:            "MaxStepsWhileLoading",
		functionName:    "f",
		script:          "def f(x=[i for i in range(1000)]):\n  return x",
		maxSteps:        100,
		wantErr:         status.Error(codes.InvalidArgument, "Failed to load script: "),
		wantPrefix:      true,
		wantErrContains: "too many steps",
	},
}

func TestNewFunction(t *testing.T) {
	for _, c := range newFunctionCases {
		t.Run(c.name, func(t *testing.T) {
			_, err := starlark.NewFunction(c.functionName, c.script, c.maxSteps, false, nil)
			requireStatus(t, c.wantErr, c.wantPrefix, err)
			if c.wantErrContains != "" {
				require.ErrorContains(t, err, c.wantErrContains)
			}
		})
	}
}

// call invokes Function.Call() with a fixed result type.
type call func(f *starlark.Function, goArgs ...any) (any, error)

// returning returns a call that converts the result to type R.
func returning[R any]() call {
	return func(f *starlark.Function, goArgs ...any) (any, error) {
		return f.Call[R](goArgs...)
	}
}

// callCases holds calls made through Function.Call(). One of goWant,
// wantErr and wantErrContains is set.
var callCases = []struct {
	name         string
	functionName string
	script       string
	maxSteps     uint64
	recursion    bool
	call         call
	goArgs       []any
	// repeat is the number of times the same Function is called. Zero
	// means once.
	repeat          int
	goWant          any
	wantErr         string
	wantErrContains string
}{
	{
		name:         "Int64",
		functionName: "add",
		script:       addScript,
		call:         returning[int64](),
		goArgs:       []any{int64(2), int64(3)},
		goWant:       int64(5),
	},
	{
		name:         "String",
		functionName: "add",
		script:       addScript,
		call:         returning[string](),
		goArgs:       []any{"foo", "bar"},
		goWant:       "foobar",
	},
	{
		name:         "Float64",
		functionName: "add",
		script:       addScript,
		call:         returning[float64](),
		goArgs:       []any{1.5, 2.0},
		goWant:       3.5,
	},
	{
		name:         "WrongResultType",
		functionName: "add",
		script:       addScript,
		call:         returning[string](),
		goArgs:       []any{int64(2), int64(3)},
		wantErr:      "expected string, got int",
	},
	{
		name:            "WrongArgumentCount",
		functionName:    "add",
		script:          addScript,
		call:            returning[int64](),
		goArgs:          []any{int64(2)},
		wantErrContains: "missing 1 argument",
	},
	{
		name:         "RecursionAllowed",
		functionName: "factorial",
		script:       factorialScript,
		recursion:    true,
		call:         returning[int64](),
		goArgs:       []any{int64(5)},
		goWant:       int64(120),
	},
	{
		name:            "RecursionDisallowed",
		functionName:    "factorial",
		script:          factorialScript,
		call:            returning[int64](),
		goArgs:          []any{int64(5)},
		wantErrContains: "called recursively",
	},
	{
		name:         "WithinMaxSteps",
		functionName: "sum",
		script:       sumScript,
		maxSteps:     1000,
		call:         returning[int64](),
		goArgs:       []any{int64(10)},
		goWant:       int64(45),
	},
	{
		name:            "MaxStepsExceeded",
		functionName:    "sum",
		script:          sumScript,
		maxSteps:        1000,
		call:            returning[int64](),
		goArgs:          []any{int64(1000)},
		wantErrContains: "too many steps",
	},
	// Steps must not accumulate across calls.
	{
		name:         "MaxStepsAppliesPerCall",
		functionName: "sum",
		script:       sumScript,
		maxSteps:     1000,
		call:         returning[int64](),
		goArgs:       []any{int64(10)},
		repeat:       100,
		goWant:       int64(45),
	},
}

func TestFunctionCall(t *testing.T) {
	for _, c := range callCases {
		t.Run(c.name, func(t *testing.T) {
			function, err := starlark.NewFunction(c.functionName, c.script, c.maxSteps, c.recursion, nil)
			require.NoError(t, err)

			for range max(c.repeat, 1) {
				goResult, err := c.call(function, c.goArgs...)
				switch {
				case c.wantErr != "":
					require.EqualError(t, err, c.wantErr)
				case c.wantErrContains != "":
					require.ErrorContains(t, err, c.wantErrContains)
				default:
					require.NoError(t, err)
					require.Equal(t, c.goWant, goResult)
				}
			}
		})
	}
}

// rawCallCases holds calls made through RawCall(), including ones with
// values that a Converter cannot construct. Either starlarkWant or
// wantErrContains is set.
var rawCallCases = []struct {
	name            string
	functionName    string
	script          string
	starlarkArgs    []go_starlark.Value
	starlarkWant    go_starlark.Value
	wantErrContains string
}{
	{
		name:         "Success",
		functionName: "add", script: addScript,
		starlarkArgs: []go_starlark.Value{go_starlark.MakeInt(2), go_starlark.MakeInt(3)},
		starlarkWant: go_starlark.MakeInt(5),
	},
	{
		name:         "EvaluationError",
		functionName: "add", script: addScript,
		starlarkArgs:    []go_starlark.Value{go_starlark.MakeInt(2), go_starlark.String("3")},
		wantErrContains: "unknown binary op: int + string",
	},
	{
		name:         "None",
		functionName: "identity", script: identityScript,
		starlarkArgs: []go_starlark.Value{go_starlark.None},
		starlarkWant: go_starlark.None,
	},
	{
		name:         "NoneType",
		functionName: "type_of", script: typeScript,
		starlarkArgs: []go_starlark.Value{go_starlark.None},
		starlarkWant: go_starlark.String("NoneType"),
	},
	{
		name:         "NoneOperand",
		functionName: "add", script: addScript,
		starlarkArgs:    []go_starlark.Value{go_starlark.None, go_starlark.MakeInt(1)},
		wantErrContains: "unknown binary op: NoneType + int",
	},
	{
		name:         "MixedList",
		functionName: "identity", script: identityScript,
		starlarkArgs: []go_starlark.Value{newMixedList()},
		starlarkWant: newMixedList(),
	},
	{
		name:         "MixedListConcatenation",
		functionName: "add", script: addScript,
		starlarkArgs: []go_starlark.Value{newList(go_starlark.MakeInt(1)), newList(go_starlark.String("a"), go_starlark.None)},
		starlarkWant: newList(go_starlark.MakeInt(1), go_starlark.String("a"), go_starlark.None),
	},
	{
		name:         "MixedDict",
		functionName: "identity", script: identityScript,
		starlarkArgs: []go_starlark.Value{newMixedDict()},
		starlarkWant: newMixedDict(),
	},
	{
		name:         "MixedDictTupleKey",
		functionName: "lookup", script: lookupScript,
		starlarkArgs: []go_starlark.Value{newMixedDict(), go_starlark.Tuple{go_starlark.True, go_starlark.Float(0.5)}},
		starlarkWant: go_starlark.None,
	},
	{
		name:         "MixedDictIntKey",
		functionName: "lookup", script: lookupScript,
		starlarkArgs: []go_starlark.Value{newMixedDict(), go_starlark.MakeInt(2)},
		starlarkWant: newList(go_starlark.None),
	},
	{
		name:         "MixedDictMissingKey",
		functionName: "lookup", script: lookupScript,
		starlarkArgs:    []go_starlark.Value{newMixedDict(), go_starlark.String("b")},
		wantErrContains: "not in dict",
	},
	{
		name:         "EmptyTuple",
		functionName: "identity", script: identityScript,
		starlarkArgs: []go_starlark.Value{go_starlark.Tuple{}},
		starlarkWant: go_starlark.Tuple{},
	},
	{
		name:         "TupleConcatenation",
		functionName: "add", script: addScript,
		starlarkArgs: []go_starlark.Value{go_starlark.Tuple{go_starlark.MakeInt(1)}, go_starlark.Tuple{go_starlark.None}},
		starlarkWant: go_starlark.Tuple{go_starlark.MakeInt(1), go_starlark.None},
	},
	{
		name:         "Set",
		functionName: "identity", script: identityScript,
		starlarkArgs: []go_starlark.Value{newSet(go_starlark.MakeInt(1), go_starlark.String("a"))},
		starlarkWant: newSet(go_starlark.MakeInt(1), go_starlark.String("a")),
	},
	{
		name:         "SetType",
		functionName: "type_of", script: typeScript,
		starlarkArgs: []go_starlark.Value{newSet()},
		starlarkWant: go_starlark.String("set"),
	},
	{
		name:         "IntBeyondInt64",
		functionName: "add", script: addScript,
		starlarkArgs: []go_starlark.Value{go_starlark.MakeUint64(math.MaxUint64), go_starlark.MakeInt(1)},
		starlarkWant: go_starlark.MakeBigInt(new(big.Int).Lsh(big.NewInt(1), 64)),
	},
	{
		name:         "BytesConcatenation",
		functionName: "add", script: addScript,
		starlarkArgs: []go_starlark.Value{go_starlark.Bytes("a"), go_starlark.Bytes("b")},
		starlarkWant: go_starlark.Bytes("ab"),
	},
}

func TestFunctionRawCall(t *testing.T) {
	for _, c := range rawCallCases {
		t.Run(c.name, func(t *testing.T) {
			function, err := starlark.NewFunction(c.functionName, c.script, 0, false, nil)
			require.NoError(t, err)

			starlarkResult, err := function.RawCall(c.starlarkArgs...)
			if c.wantErrContains != "" {
				require.ErrorContains(t, err, c.wantErrContains)
				return
			}
			require.NoError(t, err)
			equal, err := go_starlark.Equal(c.starlarkWant, starlarkResult)
			require.NoError(t, err)
			require.True(t, equal, "Expected %s, got %s", c.starlarkWant, starlarkResult)
			require.Equal(t, c.starlarkWant.Type(), starlarkResult.Type())
			require.Equal(t, c.starlarkWant.String(), starlarkResult.String())
		})
	}
}

// newConfiguration parses a Function configuration in JSON form.
func newConfiguration(t *testing.T, json string) *pb.Function {
	t.Helper()
	var configuration pb.Function
	require.NoError(t, protojson.Unmarshal([]byte(json), &configuration))
	return &configuration
}

// configurationCases holds configurations passed to
// NewFunctionFromConfiguration().
var configurationCases = []struct {
	name       string
	json       string
	wantErr    error
	wantPrefix bool
}{
	{
		name: "PassingTestVectors",
		json: `{
		"name": "add",
		"code": "def add(a, b):\n  return a + b",
		"testVectors": [
			{"args": [2, 3], "expectedOutput": 5},
			{"args": ["foo", "bar"], "expectedOutput": "foobar"},
			{"args": [[1], [2, 3]], "expectedOutput": [1, 2, 3]}
		]
	}`,
	},
	{
		name: "PassingTestVectorsWithContainersAndBooleans",
		json: `{
		"name": "lookup",
		"code": "def lookup(d, k):\n  return d[k]",
		"testVectors": [
			{"args": [{"a": true, "b": false}, "a"], "expectedOutput": true},
			{"args": [{"a": {"b": [1]}}, "a"], "expectedOutput": {"b": [1]}}
		]
	}`,
	},
	{
		name: "PassingTestVectorsWithNone",
		json: `{
		"name": "identity",
		"code": "def identity(x):\n  return x",
		"testVectors": [
			{"args": [null], "expectedOutput": null},
			{"args": [[null, 1]], "expectedOutput": [null, 1]},
			{"args": [{"a": null}], "expectedOutput": {"a": null}}
		]
	}`,
	},
	{
		name: "FailingTestVectorWithNone",
		json: `{
		"name": "identity",
		"code": "def identity(x):\n  return x",
		"testVectors": [
			{"args": [0], "expectedOutput": null}
		]
	}`,
		wantErr: status.Error(codes.FailedPrecondition, "Test vector 0: Expected output None, got 0"),
	},
	{
		name: "MissingExpectedOutput",
		json: `{
		"name": "identity",
		"code": "def identity(x):\n  return x",
		"testVectors": [
			{"args": [null]}
		]
	}`,
		wantErr:    status.Error(codes.InvalidArgument, "Test vector 0: Invalid expected output: "),
		wantPrefix: true,
	},
	{
		name: "FailingTestVector",
		json: `{
		"name": "add",
		"code": "def add(a, b):\n  return a + b",
		"testVectors": [
			{"args": [2, 3], "expectedOutput": 5},
			{"args": [2, 3], "expectedOutput": 6}
		]
	}`,
		wantErr: status.Error(codes.FailedPrecondition, "Test vector 1: Expected output 6, got 5"),
	},
	{
		name: "PassingTestVectorsWithFloats",
		json: `{
		"name": "half",
		"code": "def half(x):\n  return x / 2",
		"testVectors": [
			{"args": [3], "expectedOutput": 1.5},
			{"args": [2.5], "expectedOutput": 1.25},
			{"args": [10], "expectedOutput": 5}
		]
	}`,
	},
	{
		name: "UnsupportedValue",
		json: `{
		"name": "add",
		"code": "def add(a, b):\n  return a + b",
		"testVectors": [
			{"args": [9007199254740993, 3], "expectedOutput": 4}
		]
	}`,
		wantErr:    status.Error(codes.InvalidArgument, "Test vector 0: Invalid argument 0: "),
		wantPrefix: true,
	},
	{
		name:       "MissingDefinition",
		json:       `{"name": "add"}`,
		wantErr:    status.Error(codes.InvalidArgument, "unsupported definition"),
		wantPrefix: true,
	},
	{
		name: "FailingTestVectorCall",
		json: `{
		"name": "add",
		"code": "def add(a, b):\n  return a + b",
		"testVectors": [
			{"args": [2, 3], "expectedOutput": 5},
			{"args": [2, "3"], "expectedOutput": 5}
		]
	}`,
		wantErr:    status.Error(codes.FailedPrecondition, "Test vector 1: Failed to call function: "),
		wantPrefix: true,
	},
	{
		name: "TestVectorMutatingArgument",
		json: `{
		"name": "grow",
		"code": "def grow(x):\n  x.append(0)\n  return len(x)",
		"testVectors": [
			{"args": [[]], "expectedOutput": 1}
		]
	}`,
		wantErr:    status.Error(codes.FailedPrecondition, "Test vector 0: Failed to call function: append: cannot append to frozen list"),
		wantPrefix: true,
	},
}

func TestNewFunctionFromConfiguration(t *testing.T) {
	for _, c := range configurationCases {
		t.Run(c.name, func(t *testing.T) {
			_, err := starlark.NewFunctionFromConfiguration(newConfiguration(t, c.json), nil, nil)
			requireStatus(t, c.wantErr, c.wantPrefix, err)
		})
	}
}

// Scripts used by the tests that load a function from a file. They only
// differ in the number that is added to the argument.
const (
	addOneScript    = "def f(x):\n  return x + 1\n"
	addTwoScript    = "def f(x):\n  return x + 2\n"
	addThreeScript  = "def f(x):\n  return x + 3\n"
	syntaxErrorFile = "def f(:\n"
	wrongNameScript = "def g(x):\n  return x\n"
	recursiveScript = "def f(x):\n  return 0 if x == 0 else 1 + f(x - 1)\n"
)

// newFileConfiguration returns a configuration of a function named "f"
// that is loaded from a file.
func newFileConfiguration(path string, testVectors ...*pb.TestVector) *pb.Function {
	return &pb.Function{
		Name:        "f",
		Definition:  &pb.Function_Filepath{Filepath: path},
		TestVectors: testVectors,
	}
}

// newNumberTestVector returns a test vector with a single numeric
// argument and result.
func newNumberTestVector(goArg, goWant float64) *pb.TestVector {
	return &pb.TestVector{
		Args:           []*structpb.Value{structpb.NewNumberValue(goArg)},
		ExpectedOutput: structpb.NewNumberValue(goWant),
	}
}

// fileErrorCases holds files from which a function cannot be created. A
// nil script means that the file does not exist.
var fileErrorCases = []struct {
	name        string
	script      []byte
	testVectors []*pb.TestVector
	wantCode    codes.Code
	wantErr     string
}{
	{
		name:     "NonexistentFile",
		wantCode: codes.Unknown,
		wantErr:  "Failed to read ",
	},
	{
		name:     "SyntaxError",
		script:   []byte(syntaxErrorFile),
		wantCode: codes.InvalidArgument,
		wantErr:  "Failed to load script: ",
	},
	{
		name:     "WrongName",
		script:   []byte(wrongNameScript),
		wantCode: codes.FailedPrecondition,
		wantErr:  "Invalid source code: ",
	},
	{
		name:        "FailingTestVector",
		script:      []byte(addTwoScript),
		testVectors: []*pb.TestVector{newNumberTestVector(1, 2)},
		wantCode:    codes.FailedPrecondition,
		wantErr:     "Test vector 0: Expected output 2, got 3",
	},
}

func TestNewFunctionFromFileErrors(t *testing.T) {
	for _, c := range fileErrorCases {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "f.star")
			if c.script != nil {
				require.NoError(t, os.WriteFile(path, c.script, 0o644))
			}

			// No reloading is set up on failure, so neither a
			// program group nor a clock is needed.
			_, err := starlark.NewFunctionFromConfiguration(newFileConfiguration(path, c.testVectors...), nil, nil)
			testutil.RequirePrefixedStatus(t, status.Error(c.wantCode, c.wantErr), err)
		})
	}
}
