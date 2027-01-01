package json

import (
	"bytes"
	"strings"
	"testing"
)

func TestRegressionInvalidUTF8DecodesToReplacement(t *testing.T) {
	var s string
	if err := Unmarshal([]byte("\"\xbd\xbe\""), &s); err != nil || s != "\uFFFD\uFFFD" {
		t.Fatalf("got %q, %v", s, err)
	}
	var m map[string]string
	if err := Unmarshal([]byte("{\"k\\n\xff\":\"v\xfe\\t\"}"), &m); err != nil || m["k\n\uFFFD"] != "v\uFFFD\t" {
		t.Fatalf("got %q, %v", m, err)
	}
}

func TestRegressionCyclicValuesReturnError(t *testing.T) {
	type node struct{ Next *node }
	n := &node{}
	n.Next = n
	m := map[string]any{}
	m["self"] = m
	sl := []any{nil}
	sl[0] = sl
	type S []S
	s := make(S, 1)
	s[0] = s
	for _, v := range []any{n, m, sl, s} {
		if _, err := Marshal(v); err == nil {
			t.Errorf("%T: cycle marshaled without error", v)
		}
	}
}

func TestRegressionNonStringMapKeys(t *testing.T) {
	got, err := Marshal(map[int]string{20: "z", 3: "c", 1: "a"})
	if err != nil || string(got) != `{"1":"a","20":"z","3":"c"}` {
		t.Fatalf("encode: %s %v", got, err)
	}
	var in map[int]string
	if err := Unmarshal([]byte(`{"5":"x","-2":"y"}`), &in); err != nil || in[5] != "x" || in[-2] != "y" {
		t.Fatalf("decode: %v %v", in, err)
	}
	type name string
	var named map[name]int
	if err := Unmarshal([]byte(`{"a":1}`), &named); err != nil || named["a"] != 1 {
		t.Fatalf("named string key: %v %v", named, err)
	}
	var u map[uint8]int
	if err := Unmarshal([]byte(`{"300":1}`), &u); err == nil {
		t.Fatal("uint8 key overflow accepted")
	}
	if err := Unmarshal([]byte(`{"x":1}`), &in); err == nil {
		t.Fatal("non-numeric int key accepted")
	}
	var bad map[float64]int
	if err := Unmarshal([]byte(`{"1":1}`), &bad); err == nil {
		t.Fatal("float key type accepted")
	}
}

func TestRegressionUintOverflow(t *testing.T) {
	var v struct {
		U8  uint8
		U16 uint16
	}
	for _, in := range []string{`{"U8":256}`, `{"U16":65536}`, `{"U8":-1}`, `{"U8":1.5}`} {
		if err := Unmarshal([]byte(in), &v); err == nil {
			t.Errorf("%s accepted", in)
		}
	}
	var a any
	if err := Unmarshal([]byte(`1e400`), &a); err == nil {
		t.Error("out-of-range float into any accepted")
	}
}

func TestRegressionPointerReuse(t *testing.T) {
	type in struct{ A, B int }
	v := struct {
		P *in
		N *int
		S *[]int
	}{P: &in{A: 7}, N: new(int), S: &[]int{1}}
	orig := v.P
	if err := Unmarshal([]byte(`{"P":{"B":4},"N":5,"S":[2,3]}`), &v); err != nil {
		t.Fatal(err)
	}
	if v.P != orig || v.P.A != 7 || v.P.B != 4 || *v.N != 5 || len(*v.S) != 2 {
		t.Fatalf("existing pointers not reused: %+v", v)
	}
}

func TestRegressionControlCharInKey(t *testing.T) {
	var v struct{ A int }
	if err := Unmarshal([]byte("{\"\x17\":0}"), &v); err == nil {
		t.Fatal("control character in key accepted")
	}
}

func TestRegressionStringOptionStrict(t *testing.T) {
	var v struct {
		N int  `json:"n,string"`
		B bool `json:"b,string"`
	}
	for _, in := range []string{`{"n":12}`, `{"n":"12abc"}`, `{"n":"1 2"}`, `{"b":true}`} {
		if err := Unmarshal([]byte(in), &v); err == nil {
			t.Errorf("%s accepted", in)
		}
	}
	if err := Unmarshal([]byte(`{"n":"12","b":"true"}`), &v); err != nil || v.N != 12 || !v.B {
		t.Fatalf("valid ,string input rejected: %+v %v", v, err)
	}
	if err := Unmarshal([]byte(`{"n":null}`), &v); err != nil {
		t.Fatalf("null rejected: %v", err)
	}
}

func TestRegressionMarshalerOutputCompacted(t *testing.T) {
	got, err := Marshal(struct{ R RawMessage }{RawMessage(`{"a": 1, "b": "<x>"}`)})
	if err != nil || string(got) != `{"R":{"a":1,"b":"\u003cx\u003e"}}` {
		t.Fatalf("%s %v", got, err)
	}
	if _, err := Marshal(RawMessage(`{"a":}`)); err == nil {
		t.Fatal("invalid RawMessage accepted")
	}
}

func TestRegressionNonEmptyInterface(t *testing.T) {
	var v struct{ E error }
	if err := Unmarshal([]byte(`{"E":{}}`), &v); err == nil {
		t.Fatal("object into non-empty interface accepted")
	}
}

func TestRegressionDeepNestingRejected(t *testing.T) {
	const n = 5_000_000
	for _, open := range []string{"[", `{"a":`} {
		in := []byte(strings.Repeat(open, n))
		var a any
		var m map[string]any
		var s struct{ A any }
		if Unmarshal(in, &a) == nil || Unmarshal(in, &m) == nil || Unmarshal(in, &s) == nil || Valid(in) {
			t.Errorf("%q: deeply nested input accepted", open)
		}
	}
	for _, depth := range []int{9999, 10000, 10001} {
		in := []byte(strings.Repeat("[", depth) + strings.Repeat("]", depth))
		var a any
		if err := Unmarshal(in, &a); (err == nil) != (depth <= 10000) {
			t.Errorf("depth %d: err=%v", depth, err)
		}
		if Valid(in) != (depth <= 10000) {
			t.Errorf("Valid depth %d wrong", depth)
		}
	}
}

type infiniteOpen struct{}

func (infiniteOpen) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = '['
	}
	return len(p), nil
}

func TestRegressionEndlessNestingStream(t *testing.T) {
	var v any
	err := NewDecoder(infiniteOpen{}).Decode(&v)
	if err == nil || !strings.Contains(err.Error(), "exceeded max depth") {
		t.Fatalf("want exceeded max depth, got %v", err)
	}
}

func TestDeepTypedAndRoundTrip(t *testing.T) {
	type node struct {
		Next *node `json:"next,omitempty"`
		V    int
	}
	build := func(n int) *node {
		var head *node
		for i := 0; i < n; i++ {
			head = &node{Next: head, V: i}
		}
		return head
	}
	// Each node nests one level, so depth n encodes as n levels of objects.
	for _, n := range []int{100, 5000, 9999} {
		b, err := Marshal(build(n))
		if err != nil {
			t.Fatalf("marshal %d: %v", n, err)
		}
		var out node
		if err := Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal %d: %v", n, err)
		}
		depth := 0
		for p := &out; p != nil; p = p.Next {
			depth++
		}
		if depth != n {
			t.Fatalf("round trip depth %d, want %d", depth, n)
		}
		b2, _ := Marshal(&out)
		if !bytes.Equal(b, b2) {
			t.Fatalf("re-marshal differs at depth %d", n)
		}
	}
	// Past the limit: error, never a crash.
	if _, err := Marshal(build(10500)); err == nil {
		t.Fatal("marshal beyond max depth succeeded")
	}
	b, _ := MarshalIndentNoLimit(build(9000))
	var out node
	if err := Unmarshal(b, &out); err != nil {
		t.Fatalf("indented deep decode: %v", err)
	}
}

// MarshalIndentNoLimit marshals then indents, for the deep-structure test.
func MarshalIndentNoLimit(v any) ([]byte, error) { return MarshalIndent(v, "", " ") }
