package starlark

import (
	"fmt"

	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/starlark"
	"github.com/buildbarn/bb-storage/pkg/util"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"
	"google.golang.org/grpc/codes"
)

type Function struct {
	function *starlark.Function
	maxSteps uint64
}

func (function *Function) newThread() *starlark.Thread {
	thread := starlark.Thread{}
	thread.SetMaxExecutionSteps(function.maxSteps)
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

func (f *Function) Call[T, R StarlarkType](args ...T) (R, error) {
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
