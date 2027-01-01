package json

import (
	"bytes"
	stdjson "encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"
)

type diffText struct{ S string }

func (d diffText) MarshalText() ([]byte, error)  { return []byte("T:" + d.S), nil }
func (d *diffText) UnmarshalText(b []byte) error { d.S = string(b); return nil }

type diffMarsh struct{ N int }

func (d diffMarsh) MarshalJSON() ([]byte, error) { return []byte(fmt.Sprintf(`{"n":%d}`, d.N)), nil }

type diffEmbedded struct {
	E1 int
	E2 string `json:"e2,omitempty"`
}

type diffInner struct {
	A int `json:"a"`
	B *int
}

type diffStruct struct {
	diffEmbedded
	Name    string `json:"name"`
	Skip    string `json:"-"`
	Dash    string `json:"-,"`
	Opt     string `json:"opt,omitempty"`
	OptZ    int    `json:",omitempty"`
	Str     int    `json:"str,string"`
	StrB    bool   `json:"strb,string"`
	F32     float32
	F64     float64
	Ptr     *int
	PtrS    *string `json:",omitempty"`
	Slice   []int
	NilS    []string
	Arr     [3]int
	M       map[string]int
	MI      map[int]string
	Any     any
	Inner   diffInner
	InnerP  *diffInner
	Bytes   []byte
	T       time.Time
	Txt     diffText
	TxtKey  map[string]diffText
	Mar     diffMarsh
	MarP    *diffMarsh
	Raw     RawMessage
	U8      uint8
	I64     int64
	Html    string
	private int
}

func ip(i int) *int       { return &i }
func sp(s string) *string { return &s }

func TestDiffMarshal(t *testing.T) {
	vals := []any{
		nil, true, 0, -1, int64(math.MinInt64), uint64(math.MaxUint64), 1.5, 1e21, 1e-7, 100.0, float32(3.14), float32(1e21),
		"", "héllo <b>&</b> \u2028 \x00", []byte("abc"), []byte(nil), []int(nil), []int{}, [0]int{}, map[string]int(nil),
		map[string]any{"b": 1, "a": []any{1, "x", nil, 2.5}, "c": map[string]any{}},
		map[int]string{3: "c", 1: "a", 20: "z"}, map[diffText]int{},
		&diffStruct{}, diffStruct{
			diffEmbedded: diffEmbedded{1, "x"}, Name: "n", Skip: "s", Dash: "d", Str: 5, StrB: true, F32: 0.1, F64: 1e100,
			Ptr: ip(3), PtrS: sp(""), Slice: []int{1, 2}, Arr: [3]int{1, 2, 3}, M: map[string]int{"z": 1, "a": 2},
			MI: map[int]string{2: "b", 1: "a"}, Any: map[string]any{"k": []int{1}}, InnerP: &diffInner{A: 1, B: ip(2)},
			Bytes: []byte{0, 1, 255}, T: time.Date(2020, 1, 2, 3, 4, 5, 6, time.UTC), Txt: diffText{"q"},
			TxtKey: map[string]diffText{"x": {"y"}}, Mar: diffMarsh{1}, MarP: &diffMarsh{2}, Raw: RawMessage(`{"a": 1}`),
			U8: 200, I64: -5, Html: "<script>&</script>",
		},
		[]diffStruct{{}, {Name: "x"}}, []*diffInner{nil, {A: 1}}, [2]any{1, "a"},
		struct{ A, B int }{1, 2}, struct{ X any }{nil}, struct{ X *int }{},
		map[string]*int{"a": nil, "b": ip(1)}, time.Duration(5),
	}
	for i, v := range vals {
		got, err := Marshal(v)
		want, werr := stdjson.Marshal(v)
		if (err == nil) != (werr == nil) {
			t.Errorf("#%d %T: err mismatch got %v want %v", i, v, err, werr)
			continue
		}
		if err == nil && !bytes.Equal(got, want) {
			t.Errorf("#%d %T:\n got  %s\n want %s", i, v, got, want)
		}
	}
	for _, v := range []any{math.NaN(), math.Inf(1), float32(math.Inf(-1)), make(chan int), func() {}, map[string]any{"x": math.NaN()}, []float64{math.Inf(1)}} {
		if _, err := Marshal(v); err == nil {
			t.Errorf("%T: expected error", v)
		}
	}
	// cyclic pointer must error, not overflow the stack
	type node struct{ Next *node }
	n := &node{}
	n.Next = n
	if _, err := Marshal(n); err == nil {
		t.Errorf("cyclic value marshaled without error")
	}
}

func TestDiffMarshalIndent(t *testing.T) {
	v := map[string]any{"a": []any{1, 2, map[string]any{"b": nil}}, "c": []any{}, "d": map[string]any{}}
	got, err := MarshalIndent(v, ">", "  ")
	want, _ := stdjson.MarshalIndent(v, ">", "  ")
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("indent:\n%s\n%s", got, want)
	}
}

func TestDiffUnmarshalTyped(t *testing.T) {
	inputs := []string{
		`{}`, `null`, `{"name":"x","Name":"y","NAME":"z"}`, `{"e2":"q","E1":4}`, `{"str":"12","strb":"true"}`, `{"str":12}`,
		`{"F32":1.5,"F64":-2e3,"Ptr":5,"PtrS":"s","Slice":[1,2,3],"Arr":[1,2,3,4],"M":{"a":1},"MI":{"5":"x"}}`,
		`{"Any":{"a":[1,"b",null,true,2.5]}}`, `{"Inner":{"a":1,"B":2},"InnerP":{"a":3}}`, `{"Bytes":"AAH/"}`,
		`{"T":"2020-01-02T03:04:05Z"}`, `{"Txt":"hello","TxtKey":{"k":"v"}}`, `{"Raw":{"x": [1, 2]}}`,
		`{"U8":255}`, `{"U8":256}`, `{"U8":-1}`, `{"I64":9223372036854775808}`, `{"Name":5}`, `{"Slice":"x"}`, `{"Ptr":"x"}`,
		`{"Slice":null,"Ptr":null,"M":null}`, `{"Html":"\u003c\ud83d\ude00\ud800"}`, `{"Name":"a\u0000b"}`,
		`{"Skip":"x","-":"y","private":1}`, `{"Slice":[1,2],"Slice":[3]}`, `{"Arr":[1]}`, `{"F32":1e40}`, `{"F64":1e400}`,
		`{"Any":1e400}`, `{"Mar":{"N":1}}`, ` { "Name" : "x" } `, `{"Name":"x"} trailing`, `{"Name":"x",}`, `[1,2]`, `"s"`, `{`, ``, `{"a"}`,
		`{"Name":"\x"}`, `{"OptZ":1.5}`, `{"OptZ":1e2}`, `{"I64":-0}`, `{"F64":-0}`, `{"F64":01}`, `{"F64":1.}`, `{"F64":.5}`,
		`{"Str":"0x10"}`, `{"strb":"x"}`, `{"Bytes":null}`, `{"T":null}`, `{"Inner":null}`, `{"InnerP":null}`,
	}
	for _, in := range inputs {
		var a, b diffStruct
		e1 := Unmarshal([]byte(in), &a)
		e2 := stdjson.Unmarshal([]byte(in), &b)
		if (e1 == nil) != (e2 == nil) {
			t.Errorf("%s: err mismatch got %v want %v", in, e1, e2)
			continue
		}
		if e1 != nil {
			continue // partial state after an error is unspecified
		}
		ga, _ := stdjson.Marshal(a)
		gb, _ := stdjson.Marshal(b)
		if !bytes.Equal(ga, gb) {
			t.Errorf("%s:\n got  %s\n want %s", in, ga, gb)
		}
	}
}

func TestDiffUnmarshalAnyAndMaps(t *testing.T) {
	inputs := []string{`{"a":1,"a":2}`, `[1,2,{"x":[]}]`, `1e2`, `-0`, `123456789012345678901234567890`, `"\u00e9\ud83d\ude00"`, `{"":1}`, `[]`, `{}`, `null`, `true`,
		`[1,2,3`, `{"a":1`, `nul`, `tru`, `"abc`, `[1 2]`, `{"a" 1}`, "\"a\tb\"", `'a'`, `[,]`, `{,}`, `-`, `+1`, `0x1`, `1.5e+3`, `1E-2`}
	for _, in := range inputs {
		var a, b any
		e1 := Unmarshal([]byte(in), &a)
		e2 := stdjson.Unmarshal([]byte(in), &b)
		if (e1 == nil) != (e2 == nil) {
			t.Errorf("%s: err mismatch got %v want %v", in, e1, e2)
			continue
		}
		if e1 == nil && !reflect.DeepEqual(a, b) {
			t.Errorf("%s: got %#v want %#v", in, a, b)
		}
		var m1, m2 map[string]any
		e1, e2 = Unmarshal([]byte(in), &m1), stdjson.Unmarshal([]byte(in), &m2)
		if (e1 == nil) != (e2 == nil) || (e1 == nil && !reflect.DeepEqual(m1, m2)) {
			t.Errorf("map %s: %v %v / %#v %#v", in, e1, e2, m1, m2)
		}
	}
}

func TestDiffUnmarshalMerge(t *testing.T) {
	// Existing values must be merged/reused like encoding/json.
	a := diffStruct{Name: "keep", Slice: []int{9, 9, 9}, M: map[string]int{"old": 1}, InnerP: &diffInner{A: 7}}
	b := a
	b.Slice = []int{9, 9, 9}
	b.M = map[string]int{"old": 1}
	b.InnerP = &diffInner{A: 7}
	in := `{"Slice":[1],"M":{"new":2},"InnerP":{"B":4}}`
	if err := Unmarshal([]byte(in), &a); err != nil {
		t.Fatal(err)
	}
	if err := stdjson.Unmarshal([]byte(in), &b); err != nil {
		t.Fatal(err)
	}
	ga, _ := stdjson.Marshal(a)
	gb, _ := stdjson.Marshal(b)
	if !bytes.Equal(ga, gb) {
		t.Errorf("merge:\n got  %s\n want %s", ga, gb)
	}
}

func TestDiffValidCompactIndent(t *testing.T) {
	for _, in := range []string{`{"a": [1, 2 , {"b" : null}] }`, `[]`, `{}`, `[ ]`, `"\u003c"`, `{"a":}`, `[1,]`, `01`, `1e`, "\"\x01\"", `{"a":1}x`, ``, ` `, `"\ud800"`, "\"\xff\""} {
		if Valid([]byte(in)) != stdjson.Valid([]byte(in)) {
			t.Errorf("Valid(%q) differs", in)
		}
		var b1, b2 bytes.Buffer
		e1, e2 := Compact(&b1, []byte(in)), stdjson.Compact(&b2, []byte(in))
		if (e1 == nil) != (e2 == nil) || b1.String() != b2.String() {
			t.Errorf("Compact(%q): %q %v vs %q %v", in, b1.String(), e1, b2.String(), e2)
		}
		b1.Reset()
		b2.Reset()
		e1, e2 = Indent(&b1, []byte(in), "", "  "), stdjson.Indent(&b2, []byte(in), "", "  ")
		if (e1 == nil) != (e2 == nil) || b1.String() != b2.String() {
			t.Errorf("Indent(%q): %q %v vs %q %v", in, b1.String(), e1, b2.String(), e2)
		}
		b1.Reset()
		b2.Reset()
		HTMLEscape(&b1, []byte(in))
		stdjson.HTMLEscape(&b2, []byte(in))
		if b1.String() != b2.String() {
			t.Errorf("HTMLEscape(%q): %q vs %q", in, b1.String(), b2.String())
		}
	}
}
