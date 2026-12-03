package starlark

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"sync"

	"go.starlark.net/starlark"
	"google.golang.org/protobuf/types/known/structpb"
)

// scalar is a type constraint for the base types that can be converted
// to and from Starlark values.
type scalar interface {
	string | int64 | float64 | bool
}

// valueCodec converts between Go values and Starlark values for one
// specific slice or map type.
type valueCodec struct {
	into func(reflect.Value) starlark.Value
	from func(starlark.Value) (any, error)
}

type codecResult struct {
	codec *valueCodec
	err   error
}

// stringType is the only map key type that is supported.
var stringType = reflect.TypeFor[string]()

// Converter converts between Go values and Starlark values. It accepts
// string, int64, float64 and bool, nested arbitrarily in []T and
// map[string]T. It is safe for concurrent use, and must be created using
// NewConverter().
//
// The types in Convertible are converted without using reflection. As Go
// cannot express deeper nesting as a type constraint, other types are
// only checked at runtime. For these a conversion function is built once
// per Go type and cached.
type Converter struct {
	codecCache sync.Map // reflect.Type -> codecResult
}

// NewConverter creates a Converter. Callers should reuse it, so that
// conversion functions only need to be built once per Go type.
func NewConverter() *Converter {
	c := &Converter{}
	c.addLeafCodecs[string]()
	c.addLeafCodecs[int64]()
	c.addLeafCodecs[float64]()
	c.addLeafCodecs[bool]()
	return c
}

// IntoValue converts a Go value to a Starlark value, based on its
// dynamic type. Slices become lists, and maps become dicts with keys
// inserted in sorted order. It returns an error if the type is not
// supported.
func (c *Converter) IntoValue(t any) (starlark.Value, error) {
	switch v := t.(type) {
	case string:
		return starlark.String(v), nil
	case int64:
		return starlark.MakeInt64(v), nil
	case float64:
		return starlark.Float(v), nil
	case bool:
		return starlark.Bool(v), nil
	case []string:
		return intoList(v), nil
	case []int64:
		return intoList(v), nil
	case []float64:
		return intoList(v), nil
	case []bool:
		return intoList(v), nil
	case map[string]string:
		return intoDict(v), nil
	case map[string]int64:
		return intoDict(v), nil
	case map[string]float64:
		return intoDict(v), nil
	case map[string]bool:
		return intoDict(v), nil
	case nil:
		return nil, fmt.Errorf("unsupported value nil")
	}
	codec, err := c.codecForType(reflect.TypeOf(t))
	if err != nil {
		return nil, err
	}
	return codec.into(reflect.ValueOf(t)), nil
}

// FromValue converts a Starlark value to a Go value of type T. Slices
// require a list, and maps require a dict with string keys. It returns
// an error if T is not supported, if the value doesn't match it, or if
// an integer is outside the int64 range.
func (c *Converter) FromValue[T any](t starlark.Value) (T, error) {
	var result T
	var err error
	switch p := any(&result).(type) {
	case *string:
		*p, err = fromStringValue(t)
	case *int64:
		*p, err = fromInt64Value(t)
	case *float64:
		*p, err = fromFloatValue(t)
	case *bool:
		*p, err = fromBoolValue(t)
	case *[]string:
		*p, err = fromList[string](t)
	case *[]int64:
		*p, err = fromList[int64](t)
	case *[]float64:
		*p, err = fromList[float64](t)
	case *[]bool:
		*p, err = fromList[bool](t)
	case *map[string]string:
		*p, err = fromDict[string](t)
	case *map[string]int64:
		*p, err = fromDict[int64](t)
	case *map[string]float64:
		*p, err = fromDict[float64](t)
	case *map[string]bool:
		*p, err = fromDict[bool](t)
	default:
		codec, err := c.codecForType(reflect.TypeFor[T]())
		if err != nil {
			return result, err
		}
		value, err := codec.from(t)
		if err != nil {
			return result, err
		}
		result = value.(T)
	}
	return result, err
}

// addLeafCodecs adds the codecs for []T and map[string]T to the cache.
// These are used for the innermost layer of deeper types.
func (c *Converter) addLeafCodecs[T scalar]() {
	c.codecCache.Store(reflect.TypeFor[[]T](), codecResult{codec: &valueCodec{
		into: func(v reflect.Value) starlark.Value {
			return intoList(v.Interface().([]T))
		},
		from: func(v starlark.Value) (any, error) {
			return fromList[T](v)
		},
	}})
	c.codecCache.Store(reflect.TypeFor[map[string]T](), codecResult{codec: &valueCodec{
		into: func(v reflect.Value) starlark.Value {
			return intoDict(v.Interface().(map[string]T))
		},
		from: func(v starlark.Value) (any, error) {
			return fromDict[T](v)
		},
	}})
}

// codecForType returns the codec for a type that is not handled by the
// type switches, building and caching it on first use. Only unnamed
// slices and maps can be supported, so named types such as
// `type X string` are rejected.
func (c *Converter) codecForType(t reflect.Type) (*valueCodec, error) {
	if cached, ok := c.codecCache.Load(t); ok {
		r := cached.(codecResult)
		return r.codec, r.err
	}
	codec, err := c.buildCodec(t)
	c.codecCache.Store(t, codecResult{codec: codec, err: err})
	return codec, err
}

// buildCodec builds the codec for a type that is not in the cache yet.
func (c *Converter) buildCodec(t reflect.Type) (*valueCodec, error) {
	switch {
	case t.Kind() == reflect.Slice && t.Name() == "":
		return c.buildSliceCodec(t)
	case t.Kind() == reflect.Map && t.Name() == "" && t.Key() == stringType:
		return c.buildMapCodec(t)
	default:
		return nil, fmt.Errorf("unsupported type %s", t)
	}
}

func (c *Converter) buildSliceCodec(t reflect.Type) (*valueCodec, error) {
	elem, err := c.codecForType(t.Elem())
	if err != nil {
		return nil, err
	}
	return &valueCodec{
		into: func(v reflect.Value) starlark.Value {
			result := make([]starlark.Value, v.Len())
			for i := range result {
				result[i] = elem.into(v.Index(i))
			}
			return starlark.NewList(result)
		},
		from: func(v starlark.Value) (any, error) {
			list, ok := v.(*starlark.List)
			if !ok {
				return nil, fmt.Errorf("expected list, got %s", v.Type())
			}
			res := reflect.MakeSlice(t, list.Len(), list.Len())
			for i := range res.Len() {
				item, err := elem.from(list.Index(i))
				if err != nil {
					return nil, err
				}
				res.Index(i).Set(reflect.ValueOf(item))
			}
			return res.Interface(), nil
		},
	}, nil
}

func (c *Converter) buildMapCodec(t reflect.Type) (*valueCodec, error) {
	elem, err := c.codecForType(t.Elem())
	if err != nil {
		return nil, err
	}
	return &valueCodec{
		into: func(v reflect.Value) starlark.Value {
			keys := make([]string, 0, v.Len())
			for iter := v.MapRange(); iter.Next(); {
				keys = append(keys, iter.Key().String())
			}
			// Insert keys in sorted order, as intoDict() does.
			slices.Sort(keys)
			dict := starlark.NewDict(len(keys))
			for _, k := range keys {
				dict.SetKey(starlark.String(k), elem.into(v.MapIndex(reflect.ValueOf(k))))
			}
			return dict
		},
		from: func(v starlark.Value) (any, error) {
			dict, ok := v.(*starlark.Dict)
			if !ok {
				return nil, fmt.Errorf("expected dict, got %s", v.Type())
			}
			res := reflect.MakeMapWithSize(t, dict.Len())
			for k, item := range dict.Entries() {
				key, err := fromStringValue(k)
				if err != nil {
					return nil, fmt.Errorf("expected string key, got %s", k.Type())
				}
				value, err := elem.from(item)
				if err != nil {
					return nil, err
				}
				res.SetMapIndex(reflect.ValueOf(key), reflect.ValueOf(value))
			}
			return res.Interface(), nil
		},
	}, nil
}

// intoScalar converts a base value to a Starlark value.
func intoScalar[T scalar](t T) starlark.Value {
	switch v := any(t).(type) {
	case string:
		return starlark.String(v)
	case int64:
		return starlark.MakeInt64(v)
	case float64:
		return starlark.Float(v)
	case bool:
		return starlark.Bool(v)
	default:
		panic(fmt.Sprintf("unexpected type %T", t))
	}
}

func intoList[T scalar](t []T) starlark.Value {
	result := make([]starlark.Value, len(t))
	for i, v := range t {
		result[i] = intoScalar(v)
	}
	return starlark.NewList(result)
}

func intoDict[T scalar](t map[string]T) starlark.Value {
	dict := starlark.NewDict(len(t))
	// Insert keys in sorted order, as Starlark dicts preserve
	// insertion order, while Go maps iterate in random order.
	// This ensures that starlark expressions like:
	//
	// [ k for k in d ]
	//
	// evaluate to the same value given the same input.
	for _, k := range slices.Sorted(maps.Keys(t)) {
		dict.SetKey(starlark.String(k), intoScalar(t[k]))
	}
	return dict
}

// fromScalar converts a Starlark value to a base value.
func fromScalar[T scalar](t starlark.Value) (result T, err error) {
	switch p := any(&result).(type) {
	case *string:
		*p, err = fromStringValue(t)
	case *int64:
		*p, err = fromInt64Value(t)
	case *float64:
		*p, err = fromFloatValue(t)
	case *bool:
		*p, err = fromBoolValue(t)
	}
	return result, err
}

func fromList[T scalar](t starlark.Value) ([]T, error) {
	value, ok := t.(*starlark.List)
	if !ok {
		return nil, fmt.Errorf("expected list, got %s", t.Type())
	}
	res := make([]T, 0, value.Len())
	for v := range value.Elements() {
		item, err := fromScalar[T](v)
		if err != nil {
			return nil, err
		}
		res = append(res, item)
	}
	return res, nil
}

func fromDict[T scalar](t starlark.Value) (map[string]T, error) {
	value, ok := t.(*starlark.Dict)
	if !ok {
		return nil, fmt.Errorf("expected dict, got %s", t.Type())
	}
	res := make(map[string]T, value.Len())
	for k, v := range value.Entries() {
		key, err := fromStringValue(k)
		if err != nil {
			return nil, fmt.Errorf("expected string key, got %s", k.Type())
		}
		item, err := fromScalar[T](v)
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
