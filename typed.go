package sdk

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
)

// InputError reports an input that does not fit the type that the steps of its workflow take.
type InputError struct{ Problem string }

func (e *InputError) Error() string { return "input does not match the workflow: " + e.Problem }

// TypedActivity is an activity whose input is decoded into a struct. Make one with Typed.
type TypedActivity struct {
	input reflect.Type
	run   ActivityFunc
}

// Typed makes an activity of a function that takes the workflow input as a struct:
//
//	type Brief struct {
//		Topic    string `json:"topic" description:"What to research"`
//		MaxPages int    `json:"max_pages,omitempty"`
//	}
//
//	func research(ctx context.Context, in Brief, s *sdk.StepContext) (any, error)
//
//	sdk.Step{Name: "research", Activity: sdk.Typed(research)}
//
// Piton learns the fields from In and refuses to start a run whose input does not fit. A field
// is required unless it is a pointer or has omitempty or omitzero.
func Typed[In any](activity func(ctx context.Context, input In, sc *StepContext) (any, error)) TypedActivity {
	typed := TypedActivity{input: reflect.TypeFor[In]()}
	if activity == nil {
		return typed
	}
	typed.run = func(ctx context.Context, sc *StepContext) (any, error) {
		var input In
		if err := decodeInput(typed.input, sc.Input, &input); err != nil {
			return nil, NonRetryable(err)
		}
		return activity(ctx, input, sc)
	}
	return typed
}

// asActivity returns the function to run for a Step.Activity, and its input type if it has one.
func asActivity(activity any) (ActivityFunc, reflect.Type, error) {
	var run ActivityFunc
	var input reflect.Type
	switch a := activity.(type) {
	case nil:
	case func(context.Context, *StepContext) (any, error):
		run = a
	case ActivityFunc:
		run = a
	case TypedActivity:
		run, input = a.run, a.input
	default:
		return nil, nil, fmt.Errorf("activity is a %T, want func(context.Context, *sdk.StepContext) (any, error) or sdk.Typed(...)", activity)
	}
	if run == nil {
		return nil, nil, errors.New("missing Activity func")
	}
	return run, input, nil
}

// toObject turns the input of a run into the JSON object to send.
func toObject(input any) (map[string]any, error) {
	if input == nil {
		return nil, nil
	}
	if object, ok := input.(map[string]any); ok {
		return object, nil
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, fmt.Errorf("piton/sdk: encode input: %w", err)
	}
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil, fmt.Errorf("piton/sdk: input is a %T, want a struct or a map", input)
	}
	return object, nil
}

// checkInput reports what is wrong with an input that is about to be sent.
func checkInput(t reflect.Type, object map[string]any) error {
	schema, err := inputSchema(t)
	if err != nil {
		return err
	}
	if problems := fieldProblems(schema, object, "", true); len(problems) > 0 {
		return &InputError{Problem: strings.Join(problems, "; ")}
	}
	return unmarshalInput(object, reflect.New(t).Interface())
}

// decodeInput decodes the input of a running workflow into out. It ignores fields that t lacks.
func decodeInput(t reflect.Type, object map[string]any, out any) error {
	schema, err := inputSchema(t)
	if err != nil {
		return err
	}
	if problems := fieldProblems(schema, object, "", false); len(problems) > 0 {
		return &InputError{Problem: strings.Join(problems, "; ")}
	}
	return unmarshalInput(object, out)
}

func unmarshalInput(object map[string]any, out any) error {
	if object == nil {
		object = map[string]any{}
	}
	raw, err := json.Marshal(object)
	if err != nil {
		return fmt.Errorf("piton/sdk: encode input: %w", err)
	}
	if err = json.Unmarshal(raw, out); err == nil {
		return nil
	}
	// Say which kind of value is wrong, but never repeat it. It may be secret, and errors are
	// stored readable.
	var wrongType *json.UnmarshalTypeError
	if errors.As(err, &wrongType) {
		kind, _, _ := strings.Cut(wrongType.Value, " ")
		return &InputError{Problem: fmt.Sprintf("%s: expected %s, got %s", wrongType.Field, wrongType.Type, kind)}
	}
	return &InputError{Problem: "a field has text in the wrong format"}
}

// fieldProblems finds what encoding/json lets pass: missing fields and, if strict, unknown ones.
func fieldProblems(schema map[string]any, value any, path string, strict bool) []string {
	var problems []string
	switch value := value.(type) {
	case []any:
		items, _ := schema["items"].(map[string]any)
		for i, item := range value {
			problems = append(problems, fieldProblems(items, item, fmt.Sprintf("%s[%d]", path, i), strict)...)
		}
	case map[string]any:
		if path != "" {
			path += "."
		}
		required, _ := schema["required"].([]string)
		for _, name := range required {
			if _, ok := value[name]; !ok {
				problems = append(problems, path+name+": missing")
			}
		}
		properties, _ := schema["properties"].(map[string]any)
		rest, _ := schema["additionalProperties"].(map[string]any)
		for _, name := range slices.Sorted(maps.Keys(value)) {
			field, known := properties[name].(map[string]any)
			if !known {
				field = rest
			}
			if strict && !known && schema["additionalProperties"] == false {
				problems = append(problems, path+name+": unknown field")
			}
			problems = append(problems, fieldProblems(field, value[name], path+name, strict)...)
		}
	}
	return problems
}

var (
	timeType          = reflect.TypeFor[time.Time]()
	marshalerType     = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
)

// inputSchema returns the JSON Schema of a workflow input.
func inputSchema(t reflect.Type) (map[string]any, error) {
	base := t
	if base.Kind() == reflect.Pointer {
		base = base.Elem()
	}
	if base.Kind() != reflect.Struct || implements(base, marshalerType) || implements(base, textMarshalerType) {
		return nil, fmt.Errorf("input is a %s, want a struct", t)
	}
	return typeSchema(base, base.Name(), nil)
}

func implements(t, iface reflect.Type) bool {
	return t.Implements(iface) || reflect.PointerTo(t).Implements(iface)
}

// typeSchema describes how encoding/json writes a t. path names the field for errors, and
// parents are the structs around it.
func typeSchema(t reflect.Type, path string, parents []reflect.Type) (map[string]any, error) {
	if t.Kind() == reflect.Pointer {
		return nullable(typeSchema(t.Elem(), path, parents))
	}
	switch {
	case t == timeType:
		return map[string]any{"type": "string", "format": "date-time"}, nil
	case implements(t, marshalerType):
		return map[string]any{}, nil // it can write anything
	case implements(t, textMarshalerType):
		return map[string]any{"type": "string"}, nil
	}

	switch t.Kind() {
	case reflect.String:
		return map[string]any{"type": "string"}, nil
	case reflect.Bool:
		return map[string]any{"type": "boolean"}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return map[string]any{"type": "integer"}, nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer", "minimum": 0}, nil
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}, nil
	case reflect.Interface:
		return map[string]any{}, nil
	case reflect.Slice, reflect.Array:
		if t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 {
			return map[string]any{"type": []string{"string", "null"}, "contentEncoding": "base64"}, nil
		}
		items, err := typeSchema(t.Elem(), path+"[]", parents)
		if err != nil {
			return nil, err
		}
		schema := map[string]any{"type": "array", "items": items}
		if t.Kind() == reflect.Slice { // a nil slice becomes null
			return nullable(schema, nil)
		}
		return schema, nil
	case reflect.Map:
		values, err := typeSchema(t.Elem(), path+"[]", parents)
		if err != nil {
			return nil, err
		}
		return nullable(map[string]any{"type": "object", "additionalProperties": values}, nil)
	case reflect.Struct:
		if slices.Contains(parents, t) {
			return nil, fmt.Errorf("%s: %s contains itself, which is not supported", path, t)
		}
		return structSchema(t, path, append(slices.Clone(parents), t))
	default:
		return nil, fmt.Errorf("%s: %s is not supported in an input", path, t)
	}
}

func nullable(schema map[string]any, err error) (map[string]any, error) {
	if err != nil {
		return nil, err
	}
	if name, ok := schema["type"].(string); ok {
		schema["type"] = []string{name, "null"}
	}
	return schema, nil
}

func structSchema(t reflect.Type, path string, parents []reflect.Type) (map[string]any, error) {
	properties, required := map[string]any{}, []string{}
	var add func(t reflect.Type, optional bool) error
	add = func(t reflect.Type, optional bool) error {
		var embedded []reflect.StructField
		for i := range t.NumField() {
			field := t.Field(i)
			tag, hasTag := field.Tag.Lookup("json")
			name, options, _ := strings.Cut(tag, ",")
			if tag == "-" {
				continue
			}
			inner := field.Type
			if inner.Kind() == reflect.Pointer {
				inner = inner.Elem()
			}
			if field.Anonymous && name == "" && inner.Kind() == reflect.Struct {
				embedded = append(embedded, field)
				continue
			}
			if !field.IsExported() {
				continue
			}
			if !hasTag || name == "" {
				name = field.Name
			}
			if _, taken := properties[name]; taken {
				continue // the outer field wins, as in encoding/json
			}
			opts := strings.Split(options, ",")
			if slices.Contains(opts, "string") {
				return fmt.Errorf("%s.%s: the json option \"string\" is not supported", path, field.Name)
			}
			schema, err := typeSchema(field.Type, path+"."+field.Name, parents)
			if err != nil {
				return err
			}
			if description := field.Tag.Get("description"); description != "" {
				schema["description"] = description
			}
			properties[name] = schema
			if !optional && field.Type.Kind() != reflect.Pointer && !slices.Contains(opts, "omitempty") && !slices.Contains(opts, "omitzero") {
				required = append(required, name)
			}
		}
		for _, field := range embedded {
			inner, pointer := field.Type, false
			if inner.Kind() == reflect.Pointer {
				inner, pointer = inner.Elem(), true
			}
			if slices.Contains(parents, inner) {
				return fmt.Errorf("%s: %s contains itself, which is not supported", path, inner)
			}
			parents = append(parents, inner)
			if err := add(inner, optional || pointer); err != nil {
				return err
			}
		}
		return nil
	}
	if err := add(t, false); err != nil {
		return nil, err
	}
	schema := map[string]any{"type": "object", "title": t.Name(), "properties": properties, "additionalProperties": false}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema, nil
}
