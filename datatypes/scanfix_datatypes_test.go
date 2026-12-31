package datatypes

import (
	"errors"
	"testing"
	"time"
)

type scanfixPoint struct {
	X int `json:"x"`
	Y int `json:"y"`
}

func TestScanfixArrayMapStructJSON(t *testing.T) {
	var arr Array[int]
	if err := arr.Scan([]byte(`[1,2,3]`)); err != nil || len(arr) != 3 || arr[2] != 3 {
		t.Fatalf("Array scan []byte: %v %v", arr, err)
	}
	if err := arr.Scan("[4]"); err != nil || len(arr) != 1 || arr[0] != 4 {
		t.Fatalf("Array scan string: %v %v", arr, err)
	}
	// Already-decoded values re-encode as JSON, never %v formatting.
	if err := arr.Scan([]any{float64(5)}); err != nil || len(arr) != 1 || arr[0] != 5 {
		t.Fatalf("Array scan decoded: %v %v", arr, err)
	}
	if err := arr.Scan(int64(5)); err == nil {
		t.Fatal("Array scan int64 must error")
	}
	if arr != nil {
		t.Fatalf("Array not reset on error: %v", arr)
	}
	arr = Array[int]{1}
	if err := arr.Scan(nil); err != nil || arr != nil {
		t.Fatalf("Array NULL: %v %v", arr, err)
	}
	if v, err := Array[int](nil).Value(); err != nil || v != nil {
		t.Fatalf("nil Array Value = %#v %v, want NULL", v, err)
	}
	if v, err := (Array[int]{1, 2}).Value(); err != nil || string(v.([]byte)) != "[1,2]" {
		t.Fatalf("Array Value = %#v %v", v, err)
	}

	var m Map[string, int]
	if err := m.Scan([]byte(`{"a":1}`)); err != nil || m["a"] != 1 {
		t.Fatalf("Map scan: %v %v", m, err)
	}
	if err := m.Scan(nil); err != nil || m != nil {
		t.Fatalf("Map NULL: %v %v", m, err)
	}
	if v, err := Map[string, int](nil).Value(); err != nil || v != nil {
		t.Fatalf("nil Map Value = %#v %v, want NULL", v, err)
	}
	if v, err := (Map[string, int]{"a": 1}).Value(); err != nil || string(v.([]byte)) != `{"a":1}` {
		t.Fatalf("Map Value = %#v %v", v, err)
	}

	var st Struct[scanfixPoint]
	if err := st.Scan([]byte(`{"x":1,"y":2}`)); err != nil || st.Data.X != 1 || st.Data.Y != 2 {
		t.Fatalf("Struct scan: %+v %v", st, err)
	}
	if err := st.Scan(nil); err != nil || st.Data != (scanfixPoint{}) {
		t.Fatalf("Struct NULL: %+v %v", st, err)
	}
	if err := st.Scan(map[string]any{"x": float64(9)}); err != nil || st.Data.X != 9 {
		t.Fatalf("Struct scan decoded: %+v %v", st, err)
	}
	if err := st.Scan("not json"); err == nil || st.Data != (scanfixPoint{}) {
		t.Fatalf("Struct bad JSON: %+v %v", st, err)
	}

	var ns NullStruct[scanfixPoint]
	if err := ns.Scan([]byte(`{"x":3}`)); err != nil || !ns.Valid || ns.Data.X != 3 {
		t.Fatalf("NullStruct scan: %+v %v", ns, err)
	}
	if err := ns.Scan(nil); err != nil || ns.Valid || ns.Data != (scanfixPoint{}) {
		t.Fatalf("NullStruct NULL: %+v %v", ns, err)
	}
	if v, err := ns.Value(); err != nil || v != nil {
		t.Fatalf("invalid NullStruct Value = %#v %v, want NULL", v, err)
	}
	if err := ns.Scan("bad"); err == nil || ns.Valid {
		t.Fatalf("NullStruct bad JSON must clear Valid: %+v %v", ns, err)
	}
}

func TestScanfixAnyAndJSONTextNull(t *testing.T) {
	var a Any
	if err := a.Scan([]byte(`{"a":1}`)); err != nil || string(a) != `{"a":1}` {
		t.Fatalf("Any scan: %s %v", a, err)
	}
	if err := a.Scan("not json"); err == nil || a != nil {
		t.Fatalf("Any invalid JSON: %s %v", a, err)
	}
	if err := a.Scan(int64(1)); err == nil {
		t.Fatal("Any scan int64 must error")
	}
	a = Any(`[1]`)
	if err := a.Scan(nil); err != nil || a != nil {
		t.Fatalf("Any NULL: %s %v", a, err)
	}
	if v, err := Any(nil).Value(); err != nil || v != nil {
		t.Fatalf("nil Any Value = %#v %v, want NULL", v, err)
	}

	var j JSONText
	if err := j.Scan(nil); err != nil || string(j) != "{}" {
		t.Fatalf("JSONText NULL = %q %v, want {}", j, err)
	}
	// Scanning a different 2-byte document after NULL must not corrupt the
	// shared empty value for the next NULL scan.
	if err := j.Scan([]byte("[]")); err != nil || string(j) != "[]" {
		t.Fatalf("JSONText scan []: %q %v", j, err)
	}
	var j2 JSONText
	if err := j2.Scan(nil); err != nil || string(j2) != "{}" {
		t.Fatalf("JSONText NULL after [] = %q %v, want {}", j2, err)
	}
	if v, err := JSONText(nil).Value(); err != nil || string(v.([]byte)) != "{}" {
		t.Fatalf("empty JSONText Value = %#v %v", v, err)
	}
	if _, err := JSONText("not json").Value(); err == nil {
		t.Fatal("invalid JSONText Value must error")
	}
	if err := j.Scan(int64(1)); err == nil {
		t.Fatal("JSONText scan int64 must error")
	}

	var nj NullJSONText
	if err := nj.Scan(nil); err != nil || nj.Valid || string(nj.JSONText) != "{}" {
		t.Fatalf("NullJSONText NULL: %+v %v", nj, err)
	}
	if v, err := nj.Value(); err != nil || v != nil {
		t.Fatalf("invalid NullJSONText Value = %#v %v, want NULL", v, err)
	}
	if err := nj.Scan([]byte(`{"a":1}`)); err != nil || !nj.Valid {
		t.Fatalf("NullJSONText scan: %+v %v", nj, err)
	}
	if err := nj.Scan(int64(1)); err == nil || nj.Valid {
		t.Fatalf("NullJSONText bad scan must clear Valid: %+v %v", nj, err)
	}
}

func TestScanfixGzippedTextNullAndErrors(t *testing.T) {
	var g GzippedText
	if err := g.Scan(nil); err != nil || g != nil {
		t.Fatalf("GzippedText NULL: %q %v", g, err)
	}
	if v, err := GzippedText(nil).Value(); err != nil || v != nil {
		t.Fatalf("nil GzippedText Value = %#v %v, want NULL", v, err)
	}
	v, err := GzippedText("hello").Value()
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Scan(v.([]byte)); err != nil || string(g) != "hello" {
		t.Fatalf("GzippedText round trip: %q %v", g, err)
	}
	// Corrupt gzip data is an error and resets the destination.
	corrupt := append([]byte(nil), v.([]byte)...)
	corrupt[len(corrupt)-1] ^= 0xff
	if err := g.Scan(corrupt); err == nil {
		t.Fatal("corrupt gzip must error")
	}
	if g != nil {
		t.Fatalf("GzippedText not reset on error: %q", g)
	}
	if err := g.Scan(int64(1)); err == nil {
		t.Fatal("GzippedText scan int64 must error")
	}
	// Non-nil empty round-trips as empty text, distinct from NULL.
	ev, err := GzippedText{}.Value()
	if err != nil || ev == nil {
		t.Fatalf("empty GzippedText Value = %#v %v", ev, err)
	}
	if err := g.Scan(ev.([]byte)); err != nil || g == nil || len(g) != 0 {
		t.Fatalf("empty GzippedText round trip: %q %v", g, err)
	}
}

type scanfixBytes []byte

func (b scanfixBytes) MarshalBinary() ([]byte, error) {
	if b == nil {
		return nil, errors.New("nil scanfixBytes")
	}
	return append([]byte(nil), b...), nil
}

func (b scanfixBytes) UnmarshalBinary(data []byte) (scanfixBytes, error) {
	if len(data) == 0 {
		return nil, errors.New("empty scanfixBytes")
	}
	return append(scanfixBytes(nil), data...), nil
}

func TestScanfixBinaryNull(t *testing.T) {
	var b Binary[scanfixBytes]
	if err := b.Scan([]byte("xy")); err != nil || string(b.Data) != "xy" {
		t.Fatalf("Binary scan: %q %v", b.Data, err)
	}
	// NULL zeroes without calling UnmarshalBinary (which rejects empty).
	if err := b.Scan(nil); err != nil || b.Data != nil {
		t.Fatalf("Binary NULL: %q %v", b.Data, err)
	}
	if err := b.Scan(int64(1)); err == nil {
		t.Fatal("Binary scan int64 must error")
	}

	var nb NullBinary[scanfixBytes]
	if err := nb.Scan("xy"); err != nil || !nb.Valid || string(nb.Data) != "xy" {
		t.Fatalf("NullBinary scan: %+v %v", nb, err)
	}
	if err := nb.Scan(nil); err != nil || nb.Valid || nb.Data != nil {
		t.Fatalf("NullBinary NULL: %+v %v", nb, err)
	}
	if v, err := nb.Value(); err != nil || v != nil {
		t.Fatalf("invalid NullBinary Value = %#v %v, want NULL", v, err)
	}
	if err := nb.Scan([]byte{}); err == nil || nb.Valid {
		t.Fatalf("NullBinary failed unmarshal must clear Valid: %+v %v", nb, err)
	}
}

func TestScanfixBitBoolAndNullTime(t *testing.T) {
	var b BitBool
	if err := b.Scan(nil); err != nil || b {
		t.Fatalf("BitBool NULL: %v %v", b, err)
	}
	if err := b.Scan([]byte{1}); err != nil || !b {
		t.Fatalf("BitBool byte 1: %v %v", b, err)
	}
	if err := b.Scan([]byte{2}); err == nil {
		t.Fatal("BitBool byte 2 must error")
	}
	if err := b.Scan([]byte{}); err == nil {
		t.Fatal("BitBool empty bytes must error, not panic")
	}
	if err := b.Scan(int64(0)); err != nil || b {
		t.Fatalf("BitBool int64 0: %v %v", b, err)
	}
	if err := b.Scan(int64(2)); err == nil {
		t.Fatal("BitBool int64 2 must error")
	}

	var nt NullTime
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := nt.Scan(now); err != nil || !nt.Valid || !nt.Time.Equal(now) {
		t.Fatalf("NullTime scan: %+v %v", nt, err)
	}
	if err := nt.Scan("not a time"); err == nil || nt.Valid {
		t.Fatalf("NullTime bad scan must clear Valid: %+v %v", nt, err)
	}
	if err := nt.Scan(nil); err != nil || nt.Valid || !nt.Time.IsZero() {
		t.Fatalf("NullTime NULL: %+v %v", nt, err)
	}
	if v, err := nt.Value(); err != nil || v != nil {
		t.Fatalf("invalid NullTime Value = %#v %v, want NULL", v, err)
	}
}
