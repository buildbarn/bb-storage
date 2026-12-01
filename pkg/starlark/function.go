package starlark

import (
	"fmt"

	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/starlark"
	"github.com/buildbarn/bb-storage/pkg/util"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"
	"google.golang.org/grpc/codes"
)

// Function is a Starlark function loaded from configuration, which can be
// called with Go or Starlark values. Every call runs on a new thread, subject
// to the configured execution step limit.
type Function struct {
	function *starlark.Function
	maxSteps uint64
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

// NewFunctionFromConfiguration creates a Function by executing the script in
// the configuration. The script must define exactly one top-level binding: a
// function whose name matches the configured name.
//
// It returns InvalidArgument if the script cannot be parsed or executed, and
// FailedPrecondition if the script doesn't define the expected function. The
// step limit applies to calls, not to loading the script.
func NewFunctionFromConfiguration(config *pb.Function) (*Function, error) {
	thread := starlark.Thread{
		Name: fmt.Sprintf("loading-%s", config.Name),
	}

	globals, err := starlark.ExecFileOptions(
		loadFileOptions(config),
		&thread,
		fmt.Sprintf("%s.star", config.Name),
		config.Function,
		nil,
	)
	if err != nil {
		err = util.StatusWrapWithCode(
			err,
			codes.InvalidArgument,
			"Failed to parse script",
		)
		return nil, err
	}

	function, err := extractFunction(config.Name, globals)
	if err != nil {
		err = util.StatusWrapWithCode(
			err,
			codes.FailedPrecondition,
			"Invalid source code",
		)
		return nil, err
	}

	return &Function{
		function: function,
		maxSteps: config.MaxSteps,
	}, nil
}

// Call invokes the function with args converted to Starlark values, and
// converts the result to R. It fails if execution fails, or if the result
// cannot be converted to R.
//
// All arguments must have the same type T. To pass arguments of different
// types, use IntoValue, RawCall and FromValue.
func (f *Function) Call[T, R Convertible](args ...T) (R, error) {
	var empty R
	valueArgs := make([]starlark.Value, 0, len(args))
	for _, arg := range args {
		valueArgs = append(valueArgs, IntoValue(arg))
	}
	result, err := f.RawCall(valueArgs...)
	if err != nil {
		return empty, err
	}
	goValue, err := FromValue[R](result)
	if err != nil {
		return empty, err
	}
	return goValue, nil
}

// RawCall invokes the function with the given Starlark values as positional
// arguments, and returns its result without conversion. A configured step
// limit of zero means no limit.
func (f *Function) RawCall(args ...starlark.Value) (starlark.Value, error) {
	result, err := starlark.Call(
		f.newThread(),
		f.function,
		starlark.Tuple(args),
		nil,
	)
	if err != nil {
		return nil, err
	}
	return result, nil
}
