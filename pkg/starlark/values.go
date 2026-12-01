package starlark

import (
	"fmt"
	"maps"
	"math"
	"slices"

	"go.starlark.net/starlark"
	"google.golang.org/protobuf/types/known/structpb"
)

// Convertible is a type constraint for Go types that can be converted to and
// from Starlark values.
type Convertible interface {
	string | int | int64 | float64 | bool |
		[]string | []int | []int64 | []float64 | []bool |
		map[string]string | map[string]int | map[string]int64 |
		map[string]float64 | map[string]bool
}

func intoValues[T Convertible](t []T) starlark.Value {
	result := make([]starlark.Value, len(t))
	for i, v := range t {
		result[i] = IntoValue(v)
	}
	return starlark.NewList(result)
}

func intoDictValues[T Convertible](t map[string]T) starlark.Value {
	dict := starlark.NewDict(len(t))
	// Insert keys in sorted order, as Starlark dicts preserve
	// insertion order, while Go maps iterate in random order.
	// This ensures that starlark expressions like:
	//
	// [ k for k in d ]
	//
	// evaluate to the same value given the same input.
	for _, k := range slices.Sorted(maps.Keys(t)) {
		dict.SetKey(starlark.String(k), IntoValue(t[k]))
	}
	return starlark.Value(dict)
}

// IntoValue converts a Go value to a Starlark value. Slices become lists, and
// maps become dicts with keys inserted in sorted order.
func IntoValue[T Convertible](t T) starlark.Value {
	switch v := any(t).(type) {
	case string:
		return starlark.String(v)
	case int:
		return starlark.MakeInt(v)
	case int64:
		return starlark.MakeInt64(v)
	case float64:
		return starlark.Float(v)
	case bool:
		return starlark.Bool(v)
	case []string:
		return intoValues(v)
	case []int:
		return intoValues(v)
	case []int64:
		return intoValues(v)
	case []float64:
		return intoValues(v)
	case []bool:
		return intoValues(v)
	case map[string]string:
		return intoDictValues(v)
	case map[string]int:
		return intoDictValues(v)
	case map[string]int64:
		return intoDictValues(v)
	case map[string]float64:
		return intoDictValues(v)
	case map[string]bool:
		return intoDictValues(v)
	default:
		panic(fmt.Sprintf("unexpected type %T", t))
	}
}

func fromValues[T Convertible](t starlark.Value) ([]T, error) {
	value, ok := t.(*starlark.List)
	if !ok {
		return nil, fmt.Errorf("expected list, got %s", t.Type())
	}
	res := make([]T, 0, value.Len())
	for v := range value.Elements() {
		item, err := FromValue[T](v)
		if err != nil {
			return nil, err
		}
		res = append(res, item)
	}
	return res, nil
}

func fromValuesMap[T Convertible](t starlark.Value) (map[string]T, error) {
	value, ok := t.(*starlark.Dict)
	if !ok {
		return nil, fmt.Errorf("expected dict, got %s", t.Type())
	}
	res := make(map[string]T, value.Len())
	for k, v := range value.Entries() {
		key, err := FromValue[string](k)
		if err != nil {
			return nil, fmt.Errorf("expected string key, got %s", k.Type())
		}
		item, err := FromValue[T](v)
		if err != nil {
			return nil, err
		}
		res[key] = item
	}
	return res, nil
}

func fromStringValue(t starlark.Value) (string, error) {
	value, ok := t.(starlark.String)
	if !ok {
		return "", fmt.Errorf("expected string, got %s", t.Type())
	}
	return string(value), nil
}

func fromInt64Value(t starlark.Value) (int64, error) {
	intValue, ok := t.(starlark.Int)
	if !ok {
		return 0, fmt.Errorf("expected int, got %s", t.Type())
	}
	value, ok := intValue.Int64()
	if !ok {
		return 0, fmt.Errorf("Int value is out of int64 range")
	}
	return value, nil
}

func fromIntValue(t starlark.Value) (int, error) {
	value, err := fromInt64Value(t)
	if err != nil {
		return 0, err
	}
	if value < int64(math.MinInt32) || value > int64(math.MaxInt32) {
		return 0, fmt.Errorf("Int value is out of int range")
	}
	return int(value), nil
}

func fromFloatValue(t starlark.Value) (float64, error) {
	value, ok := t.(starlark.Float)
	if !ok {
		return 0, fmt.Errorf("expected float, got %s", t.Type())
	}
	return float64(value), nil
}

func fromBoolValue(t starlark.Value) (bool, error) {
	boolValue, ok := t.(starlark.Bool)
	if !ok {
		return false, fmt.Errorf("expected bool, got %s", t.Type())
	}
	return bool(boolValue), nil
}

// FromValue converts a Starlark value to a Go value of type T. Slices require
// a list, and maps require a dict with string keys. It returns an error if the
// type doesn't match, or if an integer is out of range. Values of type int are
// limited to the 32-bit range.
func FromValue[T Convertible](t starlark.Value) (T, error) {
	var empty T
	valueType := t.Type()

	switch any(empty).(type) {
	case string:
		value, err := fromStringValue(t)
		return any(value).(T), err
	case int:
		value, err := fromIntValue(t)
		return any(value).(T), err
	case int64:
		value, err := fromInt64Value(t)
		return any(value).(T), err
	case float64:
		value, err := fromFloatValue(t)
		return any(value).(T), err
	case bool:
		value, err := fromBoolValue(t)
		return any(value).(T), err
	case []string:
		value, err := fromValues[string](t)
		return any(value).(T), err
	case []int:
		value, err := fromValues[int](t)
		return any(value).(T), err
	case []int64:
		value, err := fromValues[int64](t)
		return any(value).(T), err
	case []float64:
		value, err := fromValues[float64](t)
		return any(value).(T), err
	case []bool:
		value, err := fromValues[bool](t)
		return any(value).(T), err
	case map[string]string:
		value, err := fromValuesMap[string](t)
		return any(value).(T), err
	case map[string]int:
		value, err := fromValuesMap[int](t)
		return any(value).(T), err
	case map[string]int64:
		value, err := fromValuesMap[int64](t)
		return any(value).(T), err
	case map[string]float64:
		value, err := fromValuesMap[float64](t)
		return any(value).(T), err
	case map[string]bool:
		value, err := fromValuesMap[bool](t)
		return any(value).(T), err
	default:
		return empty, fmt.Errorf("unexpected type %s", valueType)
	}
}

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
	// Insert keys in sorted order, as intoDictValues() does.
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
