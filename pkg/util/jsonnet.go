package util

import (
	"io"
	"os"
	"strings"

	"github.com/google/go-jsonnet"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// UnmarshalConfigurationFromFile reads a Jsonnet file, evaluates it and
// unmarshals the output into a Protobuf message.
func UnmarshalConfigurationFromFile(path string, configuration proto.Message) error {
	// Create a Jsonnet VM where all of the environment variables of
	// the current process are available through std.extVar().
	vm := jsonnet.MakeVM()
	for _, env := range os.Environ() {
		parts := strings.SplitN(env, "=", 2)
		if len(parts) != 2 {
			return status.Errorf(codes.InvalidArgument, "Invalid environment variable: %#v", env)
		}
		vm.ExtVar(parts[0], parts[1])
	}

	// Evaluate the configuration file from disk or from stdin. Files
	// on disk must be evaluated using EvaluateFile(), as that causes
	// imports to be resolved relative to the configuration file.
	// For stdin they are resolved relative to the working directory.
	var jsonnetOutput string
	var err error
	if path == "-" {
		jsonnetInput, readErr := io.ReadAll(os.Stdin)
		if readErr != nil {
			return StatusWrap(readErr, "Failed to read configuration from stdin")
		}
		jsonnetOutput, err = vm.EvaluateAnonymousSnippet(path, string(jsonnetInput))
	} else {
		jsonnetOutput, err = vm.EvaluateFile(path)
	}
	if err != nil {
		return StatusWrapf(err, "Failed to evaluate configuration")
	}

	if err := protojson.Unmarshal([]byte(jsonnetOutput), configuration); err != nil {
		return StatusWrap(err, "Failed to unmarshal configuration")
	}
	return nil
}
