package starlark

import "go.starlark.net/starlark"

type Args []starlark.Value

func (arg *Args) Add[T StarlarkType](t T) {
	*arg = append(*arg, IntoValue(t))
}

type StarlarkType interface {
	string | int | bool |
		[]string | []int | []bool |
		map[string]string | map[string]int | map[string]bool
}

func IntoValues[T StarlarkType](t []T) starlark.Value {
	result := make([]starlark.Value, len(t))
	for i, v := range t {
		result[i] = IntoValue(v)
	}
	return starlark.NewList(result)
}

func IntoDictValues[T StarlarkType](t map[string]T) starlark.Value {
	dict := starlark.NewDict(len(t))
	for k, v := range t {
		dict.SetKey(starlark.String(k), IntoValue(v))
	}
	return starlark.Value(dict)
}

func IntoValue[T StarlarkType](t T) starlark.Value {
	switch v := any(t).(type) {
	case string:
		return starlark.String(v)
	case int:
		return starlark.MakeInt(v)
	case bool:
		return starlark.Bool(v)
	case []string:
		return IntoValues(v)
	case []int:
		return IntoValues(v)
	case []bool:
		return IntoValues(v)
	case map[string]string:
		return IntoDictValues(v)
	case map[string]int:
		return IntoDictValues(v)
	case map[string]bool:
		return IntoDictValues(v)
	default:
		return nil
	}
}

func fromValue[T StarlarkType](v starlark.Value) T {
	return interface{}(v).(T)
}
