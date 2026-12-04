// Conventions of the generated types:
//   - a required, non-null property is a value; an optional or nullable one is a pointer (maps, slices and
//     json.RawMessage are nil-able as they are) — so an absent field and a zero value are told apart;
//   - an optional AND nullable property of a request is a Nullable[T]: left out, a value, or an explicit JSON null
//     (a PATCH clears a field with null);
//   - date-times are time.Time; money is always minor units as a decimal STRING (never a float);
//   - a string enumeration of the spec is a string type with one constant per value. New values may appear within
//     v1: never treat an unknown value as an error;
//   - unknown response fields are ignored, so additive API changes never break a deployed SDK; a union the spec
//     leaves open (oneOf of objects) is json.RawMessage, decoded by the caller.
package model

import (
	"bytes"
	"encoding/json"
)

// FlexString is a value the spec allows as a string or a number (a fencing token, an amount): it always encodes as a
// JSON string and decodes either form, so no precision is lost on a large integer.
type FlexString string

// UnmarshalJSON accepts a JSON string or number.
func (f *FlexString) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = FlexString(s)
		return nil
	}
	if bytes.Equal(b, []byte("null")) {
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	*f = FlexString(n.String())
	return nil
}

// MarshalJSON writes the value as a JSON string.
func (f FlexString) MarshalJSON() ([]byte, error) { return json.Marshal(string(f)) }

// Nullable is an optional request field that can also be sent as an explicit JSON null:
//
//	Nullable[string]{}                     // left out of the request (omitzero)
//	model.Value("hello")                   // "hello"
//	model.Null[string]()                   // null — clears the field
//
// In a decoded response, Set reports whether the field was present and Null whether it was null.
type Nullable[T any] struct {
	Value T
	Set   bool
	Null  bool
}

// Value is a Nullable holding v.
func Value[T any](v T) Nullable[T] { return Nullable[T]{Value: v, Set: true} }

// Null is a Nullable that encodes as JSON null.
func Null[T any]() Nullable[T] { return Nullable[T]{Set: true, Null: true} }

// IsZero reports that the field is left out (the `omitzero` tag option).
func (n Nullable[T]) IsZero() bool { return !n.Set }

// MarshalJSON writes null or the value.
func (n Nullable[T]) MarshalJSON() ([]byte, error) {
	if !n.Set || n.Null {
		return []byte("null"), nil
	}
	return json.Marshal(n.Value)
}

// UnmarshalJSON reads null or a value.
func (n *Nullable[T]) UnmarshalJSON(b []byte) error {
	n.Set = true
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		var zero T
		n.Value, n.Null = zero, true
		return nil
	}
	n.Null = false
	return json.Unmarshal(b, &n.Value)
}

// Ptr returns a pointer to v — for the optional (pointer) fields of the generated types: model.Ptr(int64(20)).
func Ptr[T any](v T) *T { return &v }
