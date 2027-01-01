package json

import (
	"bytes"
	stdjson "encoding/json"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

type user struct {
	ID     int            `json:"id"`
	Name   string         `json:"name"`
	Email  string         `json:"email,omitempty"`
	Tags   []string       `json:"tags"`
	Score  float64        `json:"score"`
	Active bool           `json:"active"`
	Meta   map[string]any `json:"meta,omitempty"`
}

var sample = user{ID: 42, Name: "Sujit <b>&", Tags: []string{"go", "json"}, Score: 9.5, Active: true,
	Meta: map[string]any{"role": "admin", "level": float64(3)}}

func TestMarshalMatchesStdlib(t *testing.T) {
	vals := []any{
		sample,
		map[string]any{"hello": "world", "n": 42, "f": 1.5, "b": true, "x": nil},
		[]any{1, "two", 3.5, false, nil, []int{1, 2}},
		"escapes \" \\ \n \t <>& \u2028 é",
		123, -4.25, true, nil,
		[]byte("hello"),
		struct {
			A int    `json:"a,string"`
			B string `json:"-"`
			C string `json:",omitempty"`
		}{A: 7, B: "hidden"},
	}
	for _, v := range vals {
		got, err := Marshal(v)
		if err != nil {
			t.Fatalf("Marshal(%#v): %v", v, err)
		}
		want, err := stdjson.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Errorf("Marshal(%#v)\n got %s\nwant %s", v, got, want)
		}
	}
}

func TestUnmarshalStruct(t *testing.T) {
	data := []byte(`{"id":42,"name":"Sujit","tags":["go","json"],"score":9.5,"active":true,"unknown":[1,2]}`)
	var u user
	if err := Unmarshal(data, &u); err != nil {
		t.Fatal(err)
	}
	if u.ID != 42 || u.Name != "Sujit" || len(u.Tags) != 2 || u.Score != 9.5 || !u.Active {
		t.Fatalf("bad unmarshal: %+v", u)
	}
}

func TestUnmarshalAny(t *testing.T) {
	data := []byte(`{"a":[1,2.5,"x",true,null],"b":{"c":"é\ud83d\ude00"}}`)
	var v any
	if err := Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	var want any
	if err := stdjson.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(v, want) {
		t.Fatalf("got %#v want %#v", v, want)
	}
}

func TestRoundtripAndValid(t *testing.T) {
	b, err := Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}
	if !Valid(b) {
		t.Fatal("Valid false")
	}
	if Valid([]byte("{bad")) {
		t.Fatal("Valid true for bad")
	}
	var u user
	if err := Unmarshal(b, &u); err != nil {
		t.Fatal(err)
	}
	if u.Name != sample.Name || u.ID != sample.ID {
		t.Fatalf("%+v", u)
	}
	ind, err := MarshalIndent(sample, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want, _ := stdjson.MarshalIndent(sample, "", "  ")
	if string(ind) != string(want) {
		t.Errorf("indent\n got %s\nwant %s", ind, want)
	}
}

func TestErrors(t *testing.T) {
	var u user
	if err := Unmarshal([]byte(`{"id":"x"}`), &u); err == nil {
		t.Fatal("expected type error")
	}
	if err := Unmarshal([]byte(`{`), &u); err == nil {
		t.Fatal("expected syntax error")
	}
	if err := Unmarshal([]byte(`{}`), u); err == nil {
		t.Fatal("expected invalid unmarshal")
	}
}

func TestStrictNumberHandling(t *testing.T) {
	for _, input := range []string{"01", "+1", "1.", ".5", "1e", "--1", "1e+"} {
		if Valid([]byte(input)) {
			t.Errorf("Valid accepted malformed number %q", input)
		}
	}
	var integer int
	if err := Unmarshal([]byte("1.9"), &integer); err == nil {
		t.Fatal("expected fractional number to fail for integer target")
	}
	got, err := Marshal(float32(0.1))
	if err != nil {
		t.Fatal(err)
	}
	want, _ := stdjson.Marshal(float32(0.1))
	if string(got) != string(want) {
		t.Fatalf("float32: got %s want %s", got, want)
	}
}

func TestMarshalRejectsInvalidCustomJSON(t *testing.T) {
	if _, err := Marshal(Number("01")); err == nil {
		t.Fatal("expected invalid Number to fail")
	}
	if _, err := Marshal(RawMessage("{")); err == nil {
		t.Fatal("expected invalid RawMessage to fail")
	}
	if _, err := Marshal(math.NaN()); err == nil {
		t.Fatal("expected NaN to fail")
	}
}

func TestDecoderReadsMultipleValuesAndDisallowsUnknownFields(t *testing.T) {
	d := NewDecoder(strings.NewReader(`{"id":1} {"id":2}`))
	var first, second user
	if err := d.Decode(&first); err != nil {
		t.Fatal(err)
	}
	if err := d.Decode(&second); err != nil {
		t.Fatal(err)
	}
	if first.ID != 1 || second.ID != 2 {
		t.Fatalf("decoded IDs = %d, %d", first.ID, second.ID)
	}
	if err := d.Decode(&second); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}

	d = NewDecoder(strings.NewReader(`{"id":1,"extra":true}`))
	d.DisallowUnknownFields()
	if err := d.Decode(&first); err == nil {
		t.Fatal("expected unknown field error")
	}
	type nested struct {
		Value int `json:"value"`
	}
	var target struct {
		Child nested `json:"child"`
	}
	d = NewDecoder(strings.NewReader(`{"child":{"extra":1}}`))
	d.DisallowUnknownFields()
	if err := d.Decode(&target); err == nil {
		t.Fatal("expected nested unknown field error")
	}
}

func TestUnmarshalShortArrayZerosRemainder(t *testing.T) {
	values := [3]int{1, 2, 3}
	if err := Unmarshal([]byte(`[9]`), &values); err != nil {
		t.Fatal(err)
	}
	if values != [3]int{9, 0, 0} {
		t.Fatalf("array = %v", values)
	}
}

func TestEmbeddedAndDirectIfaceStructs(t *testing.T) {
	type Embedded struct {
		Host string `json:"host"`
	}
	type PtrEmbedded struct {
		Port int `json:"port"`
	}
	type Config struct {
		Embedded
		*PtrEmbedded
		Enabled bool `json:"enabled"`
	}
	cfg := Config{
		Embedded:    Embedded{Host: "localhost"},
		PtrEmbedded: &PtrEmbedded{Port: 8080},
		Enabled:     true,
	}
	got, err := Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := stdjson.Marshal(cfg)
	if string(got) != string(want) {
		t.Fatalf("Marshal embedded: got %s want %s", got, want)
	}
	var decoded Config
	if err := Unmarshal(got, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Host != "localhost" || decoded.PtrEmbedded == nil || decoded.Port != 8080 || !decoded.Enabled {
		t.Fatalf("Unmarshal embedded: %+v", decoded)
	}

	// Single pointer-field struct (KindDirectIface)
	type SinglePtr struct {
		P *int `json:"p"`
	}
	x := 99
	sp := SinglePtr{P: &x}
	b, err := Marshal(sp)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"p":99}` {
		t.Fatalf("SinglePtr got %s", b)
	}
}

func TestEncoderEscapeHTMLAndHelpers(t *testing.T) {
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]string{"html": "<b>hi</b>"}); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(buf.String()) != `{"html":"<b>hi</b>"}` {
		t.Fatalf("SetEscapeHTML(false) got %q", buf.String())
	}

	buf.Reset()
	HTMLEscape(&buf, []byte(`"a<b&c>d"`))
	if buf.String() != `"a\u003cb\u0026c\u003ed"` {
		t.Fatalf("HTMLEscape got %q", buf.String())
	}

	buf.Reset()
	if err := Compact(&buf, []byte(" { \"a\" : [ 1 , 2 ] } ")); err != nil {
		t.Fatal(err)
	}
	if buf.String() != `{"a":[1,2]}` {
		t.Fatalf("Compact got %q", buf.String())
	}

	if !Valid([]byte(`{"ok":true,"arr":[1,2.5,"x\u0020y"]}`)) {
		t.Fatal("expected valid JSON")
	}
	if Valid([]byte(`{"bad":"unterminated`)) || Valid([]byte(`{"bad":"\x"}`)) {
		t.Fatal("expected invalid JSON")
	}
}

func TestTypedMarshalUnmarshalAndStreaming(t *testing.T) {
	b, err := MarshalTyped(sample)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := stdjson.Marshal(sample)
	if string(b) != string(want) {
		t.Fatalf("MarshalTyped: got %s want %s", b, want)
	}

	appended, err := MarshalAppendTyped(make([]byte, 0, 256), sample)
	if err != nil {
		t.Fatal(err)
	}
	if string(appended) != string(want) {
		t.Fatalf("MarshalAppendTyped: got %s want %s", appended, want)
	}

	var u user
	if err := UnmarshalTyped(b, &u); err != nil {
		t.Fatal(err)
	}
	if u.ID != sample.ID || u.Name != sample.Name || len(u.Tags) != len(sample.Tags) || u.Score != sample.Score || u.Active != sample.Active {
		t.Fatalf("UnmarshalTyped mismatch: %+v", u)
	}

	// Streaming TypedEncoder & TypedDecoder
	var stream bytes.Buffer
	enc := NewTypedEncoder[user](&stream)
	u1 := user{ID: 1, Name: "Alice", Active: true}
	u2 := user{ID: 2, Name: "Bob", Score: 4.5}
	if err := enc.Encode(u1); err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePtr(&u2); err != nil {
		t.Fatal(err)
	}

	dec := NewTypedDecoder[user](&stream)
	if !dec.More() {
		t.Fatal("expected More() == true")
	}
	var out1, out2 user
	if err := dec.Decode(&out1); err != nil {
		t.Fatal(err)
	}
	if err := dec.Decode(&out2); err != nil {
		t.Fatal(err)
	}
	if out1.ID != 1 || out1.Name != "Alice" || out2.ID != 2 || out2.Name != "Bob" || out2.Score != 4.5 {
		t.Fatalf("TypedDecoder mismatch: %+v, %+v", out1, out2)
	}
	if err := dec.Decode(&out2); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
	if dec.More() {
		t.Fatal("expected More() == false at EOF")
	}

	// TypedDecoder DisallowUnknownFields
	badDec := NewTypedDecoder[user](strings.NewReader(`{"id":1,"unknown_field":123}`))
	badDec.DisallowUnknownFields()
	if err := badDec.Decode(&out1); err == nil {
		t.Fatal("expected unknown field error")
	}
}

type customAppender struct{ val string }

func (a customAppender) AppendJSON(dst []byte) ([]byte, error) {
	return append(append(append(dst, `{"custom":"`...), a.val...), `"}`...), nil
}

func TestTextMarshalerAppenderAndToken(t *testing.T) {
	now := time.Date(2026, 12, 18, 8, 50, 0, 0, time.UTC)
	type event struct {
		At   time.Time      `json:"at"`
		Item customAppender `json:"item"`
	}
	ev := event{At: now, Item: customAppender{val: "ok"}}
	b, err := Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"2026-12-18T08:50:00Z"`) || !strings.Contains(string(b), `{"custom":"ok"}`) {
		t.Fatalf("unexpected Marshal output: %s", b)
	}
	var decEv struct {
		At time.Time `json:"at"`
	}
	if err := Unmarshal(b, &decEv); err != nil {
		t.Fatal(err)
	}
	if !decEv.At.Equal(now) {
		t.Fatalf("TextUnmarshaler mismatch: got %v want %v", decEv.At, now)
	}

	// Token() and InputOffset()
	dec := NewDecoder(strings.NewReader(`[1,"two",true]`))
	tok, err := dec.Token()
	if err != nil || tok != Delim('[') {
		t.Fatalf("expected '[' token, got %v, %v", tok, err)
	}
	tok, err = dec.Token()
	if err != nil || tok != float64(1) {
		t.Fatalf("expected 1, got %v, %v", tok, err)
	}
	tok, err = dec.Token()
	if err != nil || tok != "two" {
		t.Fatalf("expected two, got %v, %v", tok, err)
	}
	tok, err = dec.Token()
	if err != nil || tok != true {
		t.Fatalf("expected true, got %v, %v", tok, err)
	}
	tok, err = dec.Token()
	if err != nil || tok != Delim(']') {
		t.Fatalf("expected ']' token, got %v, %v", tok, err)
	}
	if dec.InputOffset() == 0 {
		t.Fatal("expected non-zero InputOffset")
	}
}

var sink []byte
var sinkUser user
var sinkAny any

func BenchmarkMarshalStruct(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = Marshal(sample)
	}
}
func BenchmarkMarshalStructStdlib(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = stdjson.Marshal(sample)
	}
}
func BenchmarkMarshalAppendStruct(b *testing.B) {
	b.ReportAllocs()
	buf := make([]byte, 0, 256)
	for i := 0; i < b.N; i++ {
		buf, _ = MarshalAppend(buf[:0], sample)
	}
	sink = buf
}
func BenchmarkMarshalAppendStructPtr(b *testing.B) {
	b.ReportAllocs()
	buf := make([]byte, 0, 256)
	for i := 0; i < b.N; i++ {
		buf, _ = MarshalAppend(buf[:0], &sample)
	}
	sink = buf
}
func BenchmarkValid(b *testing.B) {
	data, _ := Marshal(&sample)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if !Valid(data) {
			b.Fatal("invalid")
		}
	}
}
func BenchmarkValidStdlib(b *testing.B) {
	data, _ := stdjson.Marshal(&sample)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if !stdjson.Valid(data) {
			b.Fatal("invalid")
		}
	}
}
func BenchmarkMarshalMap(b *testing.B) {
	m := map[string]any{"hello": "world", "n": 42, "ok": true}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = Marshal(m)
	}
}
func BenchmarkMarshalMapStdlib(b *testing.B) {
	m := map[string]any{"hello": "world", "n": 42, "ok": true}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = stdjson.Marshal(m)
	}
}
func BenchmarkUnmarshalStruct(b *testing.B) {
	data, _ := Marshal(sample)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Unmarshal(data, &sinkUser)
	}
}
func BenchmarkUnmarshalStructStdlib(b *testing.B) {
	data, _ := stdjson.Marshal(sample)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = stdjson.Unmarshal(data, &sinkUser)
	}
}
func BenchmarkUnmarshalAny(b *testing.B) {
	data := []byte(`{"hello":"world","n":42,"items":[1,2,3],"ok":true}`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Unmarshal(data, &sinkAny)
	}
}
func BenchmarkUnmarshalAnyStdlib(b *testing.B) {
	data := []byte(`{"hello":"world","n":42,"items":[1,2,3],"ok":true}`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = stdjson.Unmarshal(data, &sinkAny)
	}
}
func BenchmarkMarshalTypedStruct(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink, _ = MarshalTyped(sample)
	}
}
func BenchmarkMarshalAppendTypedStruct(b *testing.B) {
	b.ReportAllocs()
	buf := make([]byte, 0, 256)
	for i := 0; i < b.N; i++ {
		buf, _ = MarshalAppendTyped(buf[:0], sample)
	}
	sink = buf
}
func BenchmarkUnmarshalTypedStruct(b *testing.B) {
	data, _ := MarshalTyped(sample)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = UnmarshalTyped(data, &sinkUser)
	}
}
func BenchmarkTypedEncoderStruct(b *testing.B) {
	enc := NewTypedEncoder[user](io.Discard)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = enc.EncodePtr(&sample)
	}
}
