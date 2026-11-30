package starlark

import (
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/starlark"
	"go.starlark.net/starlark"
)

type Function struct {
	function *starlark.Function
}

func NewFunctionFromConfiguration(config *pb.Starlark, group program.Group, clock clock.Clock) (*Function, error) {
	return nil, nil
}
