package starlark

import (
	"fmt"

	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/starlark"
	"github.com/buildbarn/bb-storage/pkg/util"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Function is a Starlark function. It can be called with Go or Starlark values.
// Every call runs on a new thread, subject to the configured execution step
// limit.
type Function struct {
	function  *starlark.Function
	maxSteps  uint64
	converter *Converter
}

func (f *Function) newThread() *starlark.Thread {
	thread := starlark.Thread{}
	thread.SetMaxExecutionSteps(f.maxSteps)
	return &thread
}

func extractFunction(
	name string,
	globals starlark.StringDict,
) (*starlark.Function, error) {
	if len(globals) != 1 {
		return nil, fmt.Errorf(
			"Expected a single top-level function , got %d top-level bindings",
			len(globals),
		)
	}

	binding, ok := globals[name]
	if !ok {
		return nil, fmt.Errorf("function %s not found at the top level", name)
	}

	function, ok := binding.(*starlark.Function)
	if !ok {
		return nil, fmt.Errorf("binding %s is not a top-level function", name)
	}
	return function, nil
}

func loadFileOptions(config *pb.Function) *syntax.FileOptions {
	return &syntax.FileOptions{
		Recursion: config.AllowRecursion,
	}
}

// NewFunction creates a Function with the given name, script and options.
// The script must define exactly one top-level binding: a function whose name
// matches the given name.
//
// It returns InvalidArgument if the script cannot be parsed or executed, and
// FailedPrecondition if the script doesn't define the expected function. The
// step limit applies separately to loading the script and to each call.
func NewFunction(
	name string,
	script string,
	maxSteps uint64,
	recursion bool,
) (*Function, error) {

	thread := starlark.Thread{
		Name: fmt.Sprintf("loading-%s", name),
	}
	thread.SetMaxExecutionSteps(maxSteps)
	globals, err := starlark.ExecFileOptions(
		&syntax.FileOptions{
			Recursion: recursion,
		},
		&thread,
		fmt.Sprintf("%s.star", name),
		script,
		nil,
	)
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.InvalidArgument, "Failed to load script")
	}

	function, err := extractFunction(name, globals)
	if err != nil {
		err = util.StatusWrapWithCode(err, codes.FailedPrecondition, "Invalid source code")
		return nil, err
	}

	return &Function{
		function:  function,
		maxSteps:  maxSteps,
		converter: NewConverter(),
	}, nil
}

// checkTestVector calls the function with the arguments of the test vector,
// and checks that the result equals the expected output.
func (f *Function) checkTestVector(t *pb.TestVector) error {
	args := make([]starlark.Value, 0, len(t.GetArgs()))
	for i, a := range t.GetArgs() {
		arg, err := fromProtoValue(a)
		if err != nil {
			return util.StatusWrapfWithCode(err, codes.InvalidArgument, "Invalid argument %d", i)
		}
		args = append(args, arg)
	}
	expected, err := fromProtoValue(t.GetExpectedOutput())
	if err != nil {
		return util.StatusWrapWithCode(err, codes.InvalidArgument, "Invalid expected output")
	}

	result, err := f.RawCall(args...)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.FailedPrecondition, "Failed to call function")
	}
	equal, err := starlark.Equal(expected, result)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.FailedPrecondition, "Failed to compare output")
	}
	if !equal {
		return status.Errorf(codes.FailedPrecondition, "Expected output %s, got %s", expected, result)
	}
	return nil
}

// NewFunctionFromConfiguration creates a Function by executing the script in
// the configuration. The script must define exactly one top-level binding: a
// function whose name matches the configured name.
//
// The function is then checked against the configured test vectors, and is only
// returned if all of them pass.
//
// It returns InvalidArgument if the script cannot be parsed or executed, or if
// a test vector contains an unsupported value. It returns FailedPrecondition if
// the script doesn't define the expected function, or if a test vector fails.
// The step limit applies separately to loading the script and to each call,
// including those made for test vectors.
func NewFunctionFromConfiguration(config *pb.Function) (*Function, error) {
	function, err := NewFunction(config.Name, config.Function, config.MaxSteps, config.AllowRecursion)
	if err != nil {
		return nil, err
	}

	for i, t := range config.TestVectors {
		if err := function.checkTestVector(t); err != nil {
			return nil, util.StatusWrapf(err, "Test vector %d", i)
		}
	}

	return function, nil
}

// Call invokes the function with args converted to Starlark values, and
// converts the result to R. Each argument is converted based on its own
// dynamic type, so arguments may have different types. Both args and R are
// limited to the types supported by Converter. Note that untyped integer
// constants are passed as int. As a result type, int is limited to the
// 32-bit range; use int64 for larger values.
//
// It fails if an argument cannot be converted, if execution fails, or if
// the result cannot be converted to R. To pass or return other values,
// such as None, use RawCall.
func (f *Function) Call[R any](args ...any) (R, error) {
	var empty R
	valueArgs := make([]starlark.Value, 0, len(args))
	for _, arg := range args {
		valueArg, err := f.converter.IntoValue(arg)
		if err != nil {
			return empty, err
		}
		valueArgs = append(valueArgs, valueArg)
	}
	result, err := f.RawCall(valueArgs...)
	if err != nil {
		return empty, err
	}
	goValue, err := f.converter.FromValue[R](result)
	if err != nil {
		return empty, err
	}
	return goValue, nil
}

// RawCall invokes the function with the given Starlark values as positional
// arguments, and returns its result without conversion. A configured step
// limit of zero means no limit.
func (f *Function) RawCall(args ...starlark.Value) (starlark.Value, error) {
	result, err := starlark.Call(f.newThread(), f.function, starlark.Tuple(args), nil)
	if err != nil {
		return nil, err
	}
	return result, nil
}
