package starlark

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"strings"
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

// extractFunction returns the function defined by a script. The script
// must have exactly one top-level binding, and it must be a function.
func extractFunction(globals starlark.StringDict) (*starlark.Function, error) {
	// Keys() returns the names in sorted order.
	names := globals.Keys()
	switch len(names) {
	case 0:
		return nil, errors.New("script has no top-level bindings, while it must define exactly one function")
	case 1:
		function, ok := globals[names[0]].(*starlark.Function)
		if !ok {
			return nil, fmt.Errorf("the only top-level binding %q is of type %s, while it must be a function", names[0], globals[names[0]].Type())
		}
		return function, nil
	default:
		bindings := make([]string, 0, len(names))
		for _, name := range names {
			bindings = append(bindings, fmt.Sprintf("%q (%s)", name, globals[name].Type()))
		}
		return nil, fmt.Errorf("script has %d top-level bindings, while it must define exactly one function: %s", len(names), strings.Join(bindings, ", "))
	}
}

func hashCode(script string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(script))
	return h.Sum32()
}

func (f *Function) loadFunction(code string) error {
	oldFunction := f.function.Load()
	codeHash := hashCode(code)
	if oldFunction != nil && codeHash == f.function.Load().hash {
		// No need to reload, this is the same code or a new Function.
		return nil
	}

	thread := starlark.Thread{
		Name: "loading",
	}
	thread.SetMaxExecutionSteps(f.maxSteps)
	globals, err := starlark.ExecFileOptions(
		&syntax.FileOptions{
			Recursion: f.recursion,
		},
		&thread,
		"function.star",
		code,
		nil,
	)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.InvalidArgument, "Failed to load script")
	}

	function, err := extractFunction(globals)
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

// NewFunction creates a Function with the given script and options. The
// script must define exactly one top-level binding: a function.
//
// It returns InvalidArgument if the script cannot be parsed or executed, and
// FailedPrecondition if the script doesn't define exactly one function. The
// step limit applies separately to loading the script and to each call.
func NewFunction(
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
	if err := newFunction.loadFunction(script); err != nil {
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
// function.
//
// The function is then checked against the configured test vectors, and is only
// returned if all of them pass.
//
// It returns InvalidArgument if the script cannot be parsed or executed, or if
// a test vector contains an unsupported value. It returns FailedPrecondition if
// the script doesn't define exactly one function, or if a test vector fails.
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
		return NewFunction(v.Code, config.MaxSteps, config.AllowRecursion, testVectors)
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

	function, err := NewFunction(code, config.MaxSteps, config.AllowRecursion, testVectors)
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
				err = function.loadFunction(newFunctionDefinition)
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
