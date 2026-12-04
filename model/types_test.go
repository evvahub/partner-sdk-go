package model

import (
	"encoding/json"
	"testing"
	"time"
)

func TestNullableIsOmittedSentOrNull(t *testing.T) {
	type patch struct {
		Bio   Nullable[string]    `json:"bio,omitzero"`
		At    Nullable[time.Time] `json:"at,omitzero"`
		Title *string             `json:"title,omitempty"`
	}
	for _, tc := range []struct {
		in   patch
		want string
	}{
		{patch{}, `{}`},
		{patch{Bio: Value("hi")}, `{"bio":"hi"}`},
		{patch{Bio: Null[string](), Title: Ptr("t")}, `{"bio":null,"title":"t"}`},
		{patch{At: Value(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC))}, `{"at":"2026-12-02T00:00:00Z"}`},
	} {
		b, err := json.Marshal(tc.in)
		if err != nil || string(b) != tc.want {
			t.Fatalf("Marshal(%+v) = %s, %v; want %s", tc.in, b, err, tc.want)
		}
	}
	var got patch
	if err := json.Unmarshal([]byte(`{"bio":null}`), &got); err != nil || !got.Bio.Set || !got.Bio.Null || got.At.Set {
		t.Fatalf("decoded %+v, %v", got, err)
	}
	if err := json.Unmarshal([]byte(`{"bio":"x"}`), &got); err != nil || !got.Bio.Set || got.Bio.Null || got.Bio.Value != "x" {
		t.Fatalf("decoded %+v, %v", got, err)
	}
}

func TestFlexStringAcceptsAStringOrANumberAndWritesAString(t *testing.T) {
	var v struct {
		Token *FlexString `json:"token"`
	}
	for in, want := range map[string]string{`{"token":"9007199254740993"}`: "9007199254740993", `{"token":42}`: "42"} {
		if err := json.Unmarshal([]byte(in), &v); err != nil || v.Token == nil || string(*v.Token) != want {
			t.Fatalf("%s → %v, %v", in, v.Token, err)
		}
	}
	b, _ := json.Marshal(FlexString("7"))
	if string(b) != `"7"` {
		t.Fatalf("Marshal = %s", b)
	}
}
