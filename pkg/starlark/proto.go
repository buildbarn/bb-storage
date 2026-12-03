package starlark

import (
	"fmt"
	"maps"
	"math"
	"slices"

	"go.starlark.net/starlark"
	"google.golang.org/protobuf/types/known/structpb"
)

func fromProtoList(value *structpb.Value_ListValue) (starlark.Value, error) {
	elements := make([]starlark.Value, 0, len(value.ListValue.GetValues()))
	for _, v := range value.ListValue.GetValues() {
		element, err := fromProtoValue(v)
		if err != nil {
			return nil, err
		}
		elements = append(elements, element)
	}
	return starlark.NewList(elements), nil
}

func fromProtoStruct(value *structpb.Value_StructValue) (starlark.Value, error) {
	fields := value.StructValue.GetFields()
	dict := starlark.NewDict(len(fields))
	// Insert keys in sorted order, as intoDict() does.
	for _, k := range slices.Sorted(maps.Keys(fields)) {
		v, err := fromProtoValue(fields[k])
		if err != nil {
			return nil, err
		}
		if err := dict.SetKey(starlark.String(k), v); err != nil {
			return nil, err
		}
	}
	return dict, nil
}

// fromProtoNumber converts a protobuf number to a Starlark int if it has no
// fractional part, and to a Starlark float otherwise.
func fromProtoNumber(value float64) (starlark.Value, error) {
	// Protobuf stores numbers as float64, so integers of this magnitude
	// may have been rounded already.
	if math.Abs(value) >= 1<<53 {
		return nil, fmt.Errorf("number %v is not within the range (-2^53, 2^53)", value)
	}
	if value != math.Trunc(value) {
		return starlark.Float(value), nil
	}
	return starlark.MakeInt64(int64(value)), nil
}

func fromProtoValue(value *structpb.Value) (starlark.Value, error) {
	switch kind := value.GetKind().(type) {
	case *structpb.Value_NullValue:
		return starlark.None, nil
	case *structpb.Value_StringValue:
		return starlark.String(kind.StringValue), nil
	case *structpb.Value_BoolValue:
		return starlark.Bool(kind.BoolValue), nil
	case *structpb.Value_NumberValue:
		return fromProtoNumber(kind.NumberValue)
	case *structpb.Value_ListValue:
		return fromProtoList(kind)
	case *structpb.Value_StructValue:
		return fromProtoStruct(kind)
	default:
		return nil, fmt.Errorf("unsupported value %v", value.AsInterface())
	}
}
