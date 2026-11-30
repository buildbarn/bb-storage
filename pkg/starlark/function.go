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
}

func (f *Function) NewArgs() *Args {
	args := make(Args, 0, f.function.NumParams())
	return &args
}

func (function *Function) newThread() *starlark.Thread {
	return &starlark.Thread{}
}

func functionIsValid(name string, globals starlark.StringDict) error {
	if len(globals) != 1 {
		return fmt.Errorf(
			"expected a single top-level function , got %d top-level bindings",
			len(globals),
		)
	}

	return nil
}

func loadFileOptions(config *pb.Function) *syntax.FileOptions {
	return &syntax.FileOptions{}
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

	if err := functionIsValid(config.Name, globals); err != nil {
		err = util.StatusWrapWithCode(
			err,
			codes.FailedPrecondition,
			"Invalid source code",
		)
		return nil, err
	}

	binding, ok := globals[config.Name]
	if !ok {
		return nil, util.StatusWrapWithCode(
			fmt.Errorf("no function named %s", config.Name),
			codes.FailedPrecondition,
			"Invalid source code",
		)
	}

	function, ok := binding.(*starlark.Function)
	if !ok {
		return nil, util.StatusWrapWithCode(
			fmt.Errorf("The name %s is not a function", config.Name),
			codes.FailedPrecondition, "Invalid source code",
		)
	}

	return &Function{function: function}, nil
}

func (f *Function) Call[T StarlarkType](args ...T) (starlark.Value, error) {
	valueArgs := f.NewArgs()
	for _, arg := range args {
		valueArgs.Add(arg)
	}
	result, err := f.CallWithArgs(valueArgs)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (f *Function) CallWithArgs(args *Args) (starlark.Value, error) {
	result, err := f.RawCall(*args...)
	if err != nil {
		return nil, err
	}
	return result, nil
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
