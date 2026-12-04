package starlark

import (
	"context"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"sync/atomic"
	"time"

	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/starlark"
	"github.com/buildbarn/bb-storage/pkg/util"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// FunctionDefinition is a wrapper around a Starlark function that includes a
// simple hash of the function's source code.
type FunctionDefinition struct {
	code *starlark.Function
	hash uint32
}

// Function is a Starlark function. It can be called with Go or Starlark values.
// Every call runs on a new thread, subject to the configured execution step
// limit.
type Function struct {
	function    atomic.Pointer[FunctionDefinition]
	maxSteps    uint64
	recursion   bool
	converter   *Converter
	testVectors []TestVector
}

func (f *Function) GetFunction() *starlark.Function {
	if function := f.function.Load(); function != nil {
		return function.code
	}
	return nil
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

func hashCode(script string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(script))
	return h.Sum32()
}

func (f *Function) loadFunction(name, code string) error {
	oldFunction := f.function.Load()
	codeHash := hashCode(code)
	if oldFunction != nil && codeHash == f.function.Load().hash {
		// No need to reload, this is the same code or a new Function.
		return nil
	}

	thread := starlark.Thread{
		Name: fmt.Sprintf("loading-%s", name),
	}
	thread.SetMaxExecutionSteps(f.maxSteps)
	globals, err := starlark.ExecFileOptions(
		&syntax.FileOptions{
			Recursion: f.recursion,
		},
		&thread,
		fmt.Sprintf("%s.star", name),
		code,
		nil,
	)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.InvalidArgument, "Failed to load script")
	}

	function, err := extractFunction(name, globals)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.FailedPrecondition, "Invalid source code")
	}

	newFunction := FunctionDefinition{
		code: function,
		hash: codeHash,
	}

	// Check test vectors before storing the new function.
	if err := f.checkTestVectors(&newFunction); err != nil {
		return err
	}

	f.function.Store(&newFunction)
	return nil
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
	testVectors []TestVector,
) (*Function, error) {
	newFunction := Function{
		maxSteps:    maxSteps,
		converter:   NewConverter(),
		testVectors: testVectors,
		recursion:   recursion,
	}
	if err := newFunction.loadFunction(name, script); err != nil {
		return nil, err
	}

	return &newFunction, nil
}

// checkTestVectors calls a given function definition with the arguments of
// each test vector, and checks that the result equals the expected output.
func (f *Function) checkTestVectors(def *FunctionDefinition) error {
	for i, t := range f.testVectors {
		result, err := starlark.Call(f.newThread(), def.code, starlark.Tuple(t.arguments), nil)
		if err != nil {
			return util.StatusWrapfWithCode(err, codes.FailedPrecondition, "Test vector %d: Failed to call function", i)
		}
		equal, err := starlark.Equal(t.expected, result)
		if err != nil {
			return util.StatusWrapfWithCode(err, codes.FailedPrecondition, "Test vector %d: Failed to compare output", i)
		}
		if !equal {
			return status.Errorf(codes.FailedPrecondition, "Test vector %d: Expected output %s, got %s", i, t.expected, result)
		}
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
func NewFunctionFromConfiguration(
	config *pb.Function,
	group program.Group,
	clock clock.Clock,
) (*Function, error) {
	switch v := config.GetDefinition().(type) {
	case *pb.Function_Code:
		testVectors, err := fromProtoTestVectors(config.TestVectors)
		if err != nil {
			return nil, err
		}
		return NewFunction(config.Name, v.Code, config.MaxSteps, config.AllowRecursion, testVectors)
	case *pb.Function_Filepath:
		return initialiseFunctionFromFilepath(config, group, clock)
	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported definition")
	}
}

func readFile(filepath string) (string, error) {
	content, err := os.ReadFile(filepath)
	if err != nil {
		return "", util.StatusWrapf(err, "Failed to read %q", filepath)
	}
	return string(content), nil
}

func initialiseFunctionFromFilepath(
	config *pb.Function,
	group program.Group,
	clock clock.Clock,
) (*Function, error) {
	filepath := config.GetFilepath()
	code, err := readFile(filepath)
	if err != nil {
		return nil, err
	}

	testVectors, err := fromProtoTestVectors(config.TestVectors)
	if err != nil {
		return nil, err
	}

	function, err := NewFunction(config.Name, code, config.MaxSteps, config.AllowRecursion, testVectors)
	if err != nil {
		return nil, err
	}

	group.Go(func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		ticker, t := clock.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-t:
				newFunctionDefinition, err := readFile(filepath)
				if err != nil {
					log.Printf("Failed to reload %s file: %v", filepath, err)
					continue
				}
				err = function.loadFunction(config.Name, newFunctionDefinition)
				if err != nil {
					log.Printf("Failed to reload %s file: %v", filepath, err)
				}
			case <-ctx.Done():
				return nil
			}
		}
	})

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
	for _, arg := range args {
		arg.Freeze()
	}
	result, err := starlark.Call(f.newThread(), f.GetFunction(), starlark.Tuple(args), nil)
	if err != nil {
		return nil, err
	}
	return result, nil
}
