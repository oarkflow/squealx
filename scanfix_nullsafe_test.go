package squealx

import (
	"database/sql"
	"math"
	"reflect"
	"testing"
	"time"
)

// scanfixScanErr scans src into dest via nullSafe and returns the error.
func scanfixScanErr(dest, src any) error {
	return (&nullSafe{dest: dest}).Scan(src)
}

func TestScanfixOverflowErrors(t *testing.T) {
	i8 := int8(7)
	if err := scanfixScanErr(&i8, int64(300)); err == nil {
		t.Fatal("300 into int8 must error, not wrap to 44")
	}
	if i8 != 7 {
		t.Fatalf("destination changed on error: %d", i8)
	}
	var i16 int16
	if err := scanfixScanErr(&i16, int64(-40000)); err == nil {
		t.Fatal("-40000 into int16 must error")
	}
	var u8 uint8
	if err := scanfixScanErr(&u8, int64(256)); err == nil {
		t.Fatal("256 into uint8 must error")
	}
	var u64 uint64
	if err := scanfixScanErr(&u64, int64(-1)); err == nil {
		t.Fatal("-1 into uint64 must error")
	}
	var i32 int32
	if err := scanfixScanErr(&i32, uint64(math.MaxUint64)); err == nil {
		t.Fatal("MaxUint64 into int32 must error")
	}
	// Named types take the slow path and must be checked too.
	ni := namedInt(3)
	if err := scanfixScanErr(&ni, int64(1<<40)); err == nil {
		t.Fatal("overflow into named int32 must error")
	}
	if ni != 3 {
		t.Fatalf("named destination changed on error: %d", ni)
	}
	// Pointer destinations.
	var pi32 *int32
	if err := scanfixScanErr(&pi32, int64(1<<40)); err == nil {
		t.Fatal("overflow into *int32 must error")
	}
	if pi32 != nil {
		t.Fatal("pointer allocated despite overflow error")
	}
	var pf32 float32
	if err := scanfixScanErr(&pf32, 1e300); err == nil {
		t.Fatal("1e300 into float32 must error, not become +Inf")
	}
}

func TestScanfixFloatToIntErrors(t *testing.T) {
	var i int
	if err := scanfixScanErr(&i, 3.9); err == nil {
		t.Fatal("3.9 into int must error, not truncate to 3")
	}
	if err := scanfixScanErr(&i, 3.0); err != nil || i != 3 {
		t.Fatalf("integral float into int: i=%d err=%v", i, err)
	}
	var i64 int64
	if err := scanfixScanErr(&i64, 1e30); err == nil {
		t.Fatal("out-of-range float into int64 must error")
	}
	if err := scanfixScanErr(&i64, math.NaN()); err == nil {
		t.Fatal("NaN into int64 must error")
	}
	var u uint
	if err := scanfixScanErr(&u, -1.0); err == nil {
		t.Fatal("-1.0 into uint must error")
	}
}

func TestScanfixIntToStringFormatsDecimal(t *testing.T) {
	var s string
	if err := scanfixScanErr(&s, int64(65)); err != nil || s != "65" {
		t.Fatalf("65 into string = %q err=%v, want \"65\" not \"A\"", s, err)
	}
	if err := scanfixScanErr(&s, 1.5); err != nil || s != "1.5" {
		t.Fatalf("1.5 into string = %q err=%v", s, err)
	}
	if err := scanfixScanErr(&s, true); err != nil || s != "true" {
		t.Fatalf("true into string = %q err=%v", s, err)
	}
	type text string
	var tx text
	if err := scanfixScanErr(&tx, int64(65)); err != nil || tx != "65" {
		t.Fatalf("65 into named string = %q err=%v", tx, err)
	}
}

func TestScanfixBoolFromInt(t *testing.T) {
	var b bool
	if err := scanfixScanErr(&b, int64(1)); err != nil || !b {
		t.Fatalf("1 into bool: b=%v err=%v", b, err)
	}
	if err := scanfixScanErr(&b, int64(0)); err != nil || b {
		t.Fatalf("0 into bool: b=%v err=%v", b, err)
	}
	if err := scanfixScanErr(&b, int64(2)); err == nil {
		t.Fatal("2 into bool must error")
	}
	var pb *bool
	if err := scanfixScanErr(&pb, int64(-1)); err == nil {
		t.Fatal("-1 into *bool must error")
	}
	if pb != nil {
		t.Fatal("pointer allocated despite bool error")
	}
	// MySQL BIT(1) raw byte.
	if err := scanfixScanErr(&b, []byte{1}); err != nil || !b {
		t.Fatalf("BIT(1) byte into bool: b=%v err=%v", b, err)
	}
	if err := scanfixScanErr(&b, []byte{2}); err == nil {
		t.Fatal("raw byte 2 into bool must error")
	}
}

func TestScanfixMismatchAndParseErrors(t *testing.T) {
	i := 9
	for _, src := range []any{"abc", "", "null", "3.5", true, time.Now()} {
		if err := scanfixScanErr(&i, src); err == nil {
			t.Errorf("%#v into int must error, not zero", src)
		}
		if i != 9 {
			t.Fatalf("destination changed on error for %#v: %d", src, i)
		}
	}
	var s string
	// Only actual nil is NULL: "null" and "" are data for a string field.
	if err := scanfixScanErr(&s, "null"); err != nil || s != "null" {
		t.Fatalf("\"null\" into string = %q err=%v", s, err)
	}
	if err := scanfixScanErr(&s, ""); err != nil || s != "" {
		t.Fatalf("empty into string = %q err=%v", s, err)
	}
	s = "x"
	if err := scanfixScanErr(&s, nil); err != nil || s != "" {
		t.Fatalf("NULL into string = %q err=%v", s, err)
	}
	var tm time.Time
	if err := scanfixScanErr(&tm, "not a time"); err == nil {
		t.Fatal("unparseable time must error")
	}
	if err := scanfixScanErr(&tm, int64(123)); err == nil {
		t.Fatal("int into time.Time must error")
	}
	var pi *int64
	if err := scanfixScanErr(&pi, "abc"); err == nil {
		t.Fatal("unparseable string into *int64 must error, not zero")
	}
	if pi != nil {
		t.Fatal("pointer allocated despite parse error")
	}
}

func TestScanfixLegitimateConversions(t *testing.T) {
	var i int
	if err := scanfixScanErr(&i, "123"); err != nil || i != 123 {
		t.Fatalf("\"123\" into int: %d %v", i, err)
	}
	if err := scanfixScanErr(&i, []byte(" -42 ")); err != nil || i != -42 {
		t.Fatalf("bytes into int: %d %v", i, err)
	}
	var f float64
	if err := scanfixScanErr(&f, int64(7)); err != nil || f != 7 {
		t.Fatalf("int into float64: %v %v", f, err)
	}
	var f32 float32
	if err := scanfixScanErr(&f32, int64(7)); err != nil || f32 != 7 {
		t.Fatalf("int into float32: %v %v", f32, err)
	}
	var s string
	if err := scanfixScanErr(&s, []byte("bytes")); err != nil || s != "bytes" {
		t.Fatalf("[]byte into string: %q %v", s, err)
	}
	src := []byte("raw")
	var bs []byte
	if err := scanfixScanErr(&bs, src); err != nil || string(bs) != "raw" {
		t.Fatalf("[]byte into []byte: %q %v", bs, err)
	}
	src[0] = 'X'
	if string(bs) != "raw" {
		t.Fatal("[]byte destination aliases driver buffer")
	}
	var tm time.Time
	if err := scanfixScanErr(&tm, "2024-01-02 03:04:05"); err != nil || tm.Year() != 2024 {
		t.Fatalf("time string: %v %v", tm, err)
	}
	type payload struct {
		A int `json:"a"`
	}
	var p payload
	if err := scanfixScanErr(&p, []byte(`{"a":5}`)); err != nil || p.A != 5 {
		t.Fatalf("JSON into struct: %+v %v", p, err)
	}
	if err := scanfixScanErr(&p, int64(5)); err == nil {
		t.Fatal("int into struct must error, not be formatted as JSON")
	}
	var nums []int
	if err := scanfixScanErr(&nums, "[1,2]"); err != nil || len(nums) != 2 {
		t.Fatalf("JSON into slice: %v %v", nums, err)
	}
	if err := scanfixScanErr(&nums, "not json"); err == nil {
		t.Fatal("invalid JSON into slice must error")
	}
}

func TestScanfixConvertMapValueStrict(t *testing.T) {
	cases := []struct {
		raw    any
		target reflect.Type
		want   any // nil means error expected
	}{
		{int64(300), reflect.TypeOf(int8(0)), nil},
		{int64(44), reflect.TypeOf(int8(0)), int8(44)},
		{3.9, reflect.TypeOf(0), nil},
		{3.0, reflect.TypeOf(0), 3},
		{int64(65), reflect.TypeOf(""), "65"},
		{int64(2), reflect.TypeOf(false), nil},
		{int64(1), reflect.TypeOf(false), true},
		{"abc", reflect.TypeOf(0), nil},
		{"123", reflect.TypeOf(0), 123},
		{int64(7), reflect.TypeOf(0.0), 7.0},
		{1e300, reflect.TypeOf(float32(0)), nil},
		{true, reflect.TypeOf(0), nil},
		{nil, reflect.TypeOf(0), 0},
		{int64(300), reflect.TypeOf((*int8)(nil)), nil},
	}
	for _, tc := range cases {
		got, err := convertMapValue(tc.raw, tc.target)
		if tc.want == nil {
			if err == nil {
				t.Errorf("convertMapValue(%#v, %s) = %v, want error", tc.raw, tc.target, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("convertMapValue(%#v, %s) error: %v", tc.raw, tc.target, err)
			continue
		}
		if !reflect.DeepEqual(got.Interface(), tc.want) {
			t.Errorf("convertMapValue(%#v, %s) = %#v, want %#v", tc.raw, tc.target, got.Interface(), tc.want)
		}
	}
}

func TestScanfixBytesToAnyErr(t *testing.T) {
	if _, err := bytesToAnyErr([]byte("abc"), "INT"); err == nil {
		t.Fatal("unparseable INT bytes must error")
	}
	// TINYINT is numeric, not boolean.
	v, err := bytesToAnyErr([]byte("127"), "TINYINT")
	if err != nil || v != int64(127) {
		t.Fatalf("TINYINT 127 = %#v %v", v, err)
	}
	v, err = bytesToAnyErr([]byte{1}, "BIT")
	if err != nil || v != true {
		t.Fatalf("BIT raw byte = %#v %v", v, err)
	}
	v, err = bytesToAnyErr([]byte("active"), "ENUM")
	if err != nil || v != "active" {
		t.Fatalf("ENUM text = %#v %v", v, err)
	}
}

// scanfixRows is a fake Rowsi feeding fixed driver values row by row.
type scanfixRows struct {
	columns []string
	rows    [][]any
	n       int
}

func (r *scanfixRows) Close() error                            { return nil }
func (r *scanfixRows) Columns() ([]string, error)              { return r.columns, nil }
func (r *scanfixRows) ColumnTypes() ([]*sql.ColumnType, error) { return nil, nil }
func (r *scanfixRows) Err() error                              { return nil }
func (r *scanfixRows) Next() bool {
	if r.n >= len(r.rows) {
		return false
	}
	r.n++
	return true
}
func (r *scanfixRows) Scan(dest ...any) error {
	row := r.rows[r.n-1]
	for i, d := range dest {
		if scanner, ok := d.(sql.Scanner); ok {
			if err := scanner.Scan(row[i]); err != nil {
				return err
			}
			continue
		}
		reflect.ValueOf(d).Elem().Set(reflect.ValueOf(row[i]))
	}
	return nil
}

func TestScanfixScanAllAliasAndStrictStructScan(t *testing.T) {
	type rec struct {
		N    int8   `db:"n"`
		Name string `db:"name"`
	}
	rows := &scanfixRows{
		columns: []string{"n", "name"},
		rows:    [][]any{{int64(1), "a"}, {int64(2), int64(65)}},
	}
	var dest []rec
	if err := ScanAll(rows, &dest, true); err != nil {
		t.Fatal(err)
	}
	if len(dest) != 2 || dest[0].N != 1 || dest[1].Name != "65" {
		t.Fatalf("ScanAll dest = %+v", dest)
	}
	// The deprecated spelling keeps working.
	rows.n = 0
	dest = nil
	if err := ScannAll(rows, &dest, true); err != nil || len(dest) != 2 {
		t.Fatalf("ScannAll dest = %+v err=%v", dest, err)
	}
	// Overflow in a struct field is an error, not a wrapped value.
	bad := &scanfixRows{
		columns: []string{"n", "name"},
		rows:    [][]any{{int64(300), "a"}},
	}
	dest = nil
	if err := ScanAll(bad, &dest, true); err == nil {
		t.Fatal("300 into int8 struct field must error")
	}
	// NULL still zeroes.
	nulls := &scanfixRows{
		columns: []string{"n", "name"},
		rows:    [][]any{{nil, nil}},
	}
	dest = nil
	if err := ScanAll(nulls, &dest, true); err != nil || len(dest) != 1 || dest[0].N != 0 || dest[0].Name != "" {
		t.Fatalf("NULL row dest = %+v err=%v", dest, err)
	}
}

func TestScanfixMoreEdges(t *testing.T) {
	type blob []byte
	var bl blob
	if err := scanfixScanErr(&bl, "abc"); err != nil || string(bl) != "abc" {
		t.Fatalf("string into named []byte: %q %v", bl, err)
	}
	if err := scanfixScanErr(&bl, []byte("xy")); err != nil || string(bl) != "xy" {
		t.Fatalf("[]byte into named []byte: %q %v", bl, err)
	}
	var d time.Duration
	if err := scanfixScanErr(&d, "1.5s"); err != nil || d != 1500*time.Millisecond {
		t.Fatalf("duration string: %v %v", d, err)
	}
	var pi8 *int8
	if err := scanfixScanErr(&pi8, int64(300)); err == nil || pi8 != nil {
		t.Fatalf("300 into *int8: %v %v", pi8, err)
	}
	// Native-null-handling fields (sql.NullString) reuse the cached wrapper
	// decision across rows and must retarget to each row's field.
	type rec struct {
		Name sql.NullString `db:"name"`
		N    int            `db:"n"`
	}
	rows := &scanfixRows{
		columns: []string{"name", "n"},
		rows:    [][]any{{"a", int64(1)}, {nil, int64(2)}, {"c", int64(3)}},
	}
	var dest []rec
	if err := ScanAll(rows, &dest, true); err != nil {
		t.Fatal(err)
	}
	if len(dest) != 3 || dest[0].Name.String != "a" || dest[1].Name.Valid || dest[2].Name.String != "c" || dest[2].N != 3 {
		t.Fatalf("native field rows = %+v", dest)
	}
	// Map scans surface column parse errors instead of mistyped strings.
	ms := newMapRowScanner([]string{"n"}, nil)
	ms.typeNames[0] = "INT"
	bad := &scanfixRows{columns: []string{"n"}, rows: [][]any{{[]byte("abc")}}}
	bad.Next()
	if _, err := ms.scan(bad); err == nil {
		t.Fatal("map scan of unparseable INT must error")
	}
}
