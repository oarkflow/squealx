package datatypes

import (
	"bytes"
	"compress/gzip"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/squealx/json"

	"github.com/oarkflow/date"
)

// NULL handling across this package is consistent: scanning a nil source
// (SQL NULL) zeroes the destination and, for the Null* types, clears Valid;
// Valid is set only after a successful scan of a non-NULL value, so a failed
// scan never leaves Valid=true over stale or partial data. On the way out,
// nil Array/Map/Any/GzippedText and invalid Null* values produce SQL NULL.
// The documented exceptions are the non-null wrappers Struct, Binary, Time,
// BitBool, and JSONText, which cannot represent NULL in Value: JSONText
// scans NULL as "{}" (use NullJSONText to preserve NULL).

// decodeJSONScan JSON-decodes a driver value into dest (a pointer). Text
// sources ([]byte, string, and named byte-slice/string types) are decoded
// directly; any other value must already be a decoded Go value and is
// re-encoded with json.Marshal — never formatted with %v, which would
// produce Go syntax instead of JSON. Callers handle nil (NULL) themselves.
func decodeJSONScan(val any, dest any) error {
	switch v := val.(type) {
	case []byte:
		return json.Unmarshal(v, dest)
	case string:
		return json.Unmarshal([]byte(v), dest)
	}
	rv := reflect.ValueOf(val)
	if rv.IsValid() {
		switch {
		case rv.Kind() == reflect.String:
			return json.Unmarshal([]byte(rv.String()), dest)
		case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
			return json.Unmarshal(rv.Bytes(), dest)
		}
	}
	data, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("datatypes: cannot scan %T as JSON: %w", val, err)
	}
	return json.Unmarshal(data, dest)
}

// Serializable data marshal/unmarshal constraint for Binary type.
type Serializable[T any] interface {
	MarshalBinary() ([]byte, error)
	UnmarshalBinary(data []byte) (T, error)
}

// Binary[T] transparently marshals data being submitted to a database and
// unmarshals data being scanned from a database. Scanning NULL zeroes Data
// without calling UnmarshalBinary; use NullBinary to preserve NULL.
type Binary[T Serializable[T]] struct {
	Data T
}

// NullBinary[T] represents a Binary that may be null.
type NullBinary[T Serializable[T]] struct {
	Data  T
	Valid bool // Valid is true if Binary is not NULL
}

// Value implements driver.Valuer, marshaling the raw value of this Binary[T].
func (b Binary[T]) Value() (driver.Value, error) {
	return b.Data.MarshalBinary()
}

// Scan implements sql.Scanner, unmarshaling the value coming off the wire
// and storing the raw result in the Binary[T]. A nil source (NULL) zeroes
// Data; on error Data is zero.
func (b *Binary[T]) Scan(src any) error {
	var zero T
	b.Data = zero
	if src == nil {
		return nil
	}
	source, err := binaryScanBytes(src)
	if err != nil {
		return err
	}
	data, err := b.Data.UnmarshalBinary(source)
	if err != nil {
		return err
	}
	b.Data = data
	return nil
}

// Value implements driver.Valuer, marshaling the raw value of this
// NullBinary[T], or returning nil (SQL NULL) if not Valid.
func (b NullBinary[T]) Value() (driver.Value, error) {
	if !b.Valid {
		return nil, nil
	}
	return b.Data.MarshalBinary()
}

// Scan implements sql.Scanner. A nil source (NULL) zeroes Data and clears
// Valid; Valid is set only after a successful unmarshal.
func (b *NullBinary[T]) Scan(src any) error {
	var zero T
	b.Data, b.Valid = zero, false
	if src == nil {
		return nil
	}
	source, err := binaryScanBytes(src)
	if err != nil {
		return err
	}
	data, err := b.Data.UnmarshalBinary(source)
	if err != nil {
		return err
	}
	b.Data, b.Valid = data, true
	return nil
}

func binaryScanBytes(src any) ([]byte, error) {
	switch t := src.(type) {
	case string:
		return []byte(t), nil
	case []byte:
		return t, nil
	default:
		return nil, fmt.Errorf("datatypes: incompatible type %T for Binary: expected []byte/string or nil", src)
	}
}

// GzippedText is a []byte which transparently gzips data being submitted to
// a database and ungzips data being scanned from a database. NULL handling:
// a nil GzippedText is SQL NULL (Value returns nil) and scanning NULL sets
// it to nil; a non-nil empty value round-trips as gzipped empty text.
type GzippedText []byte

// MaxGzipDecompressedSize caps the decompressed size accepted by
// GzippedText.Scan to guard against gzip bombs. Default 256MB; 0 = unlimited.
var MaxGzipDecompressedSize int64 = 256 << 20

// Value implements driver.Valuer, gzipping the raw value of this
// GzippedText, or returning nil (SQL NULL) for a nil value. Write and close
// errors are returned, never ignored.
func (g GzippedText) Value() (driver.Value, error) {
	if g == nil {
		return nil, nil
	}
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(g); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Scan implements sql.Scanner, ungzipping the value coming off the wire and
// storing the raw result in the GzippedText. A nil source (NULL) sets it to
// nil; on error it is reset to nil so no stale row survives.
func (g *GzippedText) Scan(src any) error {
	*g = nil
	if src == nil {
		return nil
	}
	var source []byte
	switch src := src.(type) {
	case string:
		source = []byte(src)
	case []byte:
		source = src
	default:
		return fmt.Errorf("datatypes: incompatible type %T for GzippedText: expected []byte/string or nil", src)
	}
	reader, err := gzip.NewReader(bytes.NewReader(source))
	if err != nil {
		return err
	}
	var src2 io.Reader = reader
	if MaxGzipDecompressedSize > 0 {
		src2 = io.LimitReader(reader, MaxGzipDecompressedSize+1)
	}
	b, readErr := io.ReadAll(src2)
	closeErr := reader.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	if MaxGzipDecompressedSize > 0 && int64(len(b)) > MaxGzipDecompressedSize {
		return fmt.Errorf("GzippedText: decompressed size exceeds MaxGzipDecompressedSize (%d bytes)", MaxGzipDecompressedSize)
	}
	*g = GzippedText(b)
	return nil
}

// JSONText is a json.RawMessage, which is a []byte underneath. Value
// validates the JSON and returns an error if it is not valid; Scan does no
// validation. JSONText additionally implements Unmarshal, which unmarshals
// the JSON within to an any.
//
// NULL handling: JSONText is a non-null type — scanning NULL or an empty
// value yields "{}" and Value of an empty JSONText is "{}". Use
// NullJSONText when NULL must round-trip.
type JSONText json.RawMessage

var emptyJSON = JSONText("{}")

// MarshalJSON returns the JSON encoding of j ("{}" when empty). The result
// is a copy; mutating it cannot corrupt j or the shared empty value.
func (j JSONText) MarshalJSON() ([]byte, error) {
	if len(j) == 0 {
		return append([]byte(nil), emptyJSON...), nil
	}
	return append([]byte(nil), j...), nil
}

// UnmarshalJSON sets *j to a copy of data.
func (j *JSONText) UnmarshalJSON(data []byte) error {
	if j == nil {
		return errors.New("JSONText: UnmarshalJSON on nil pointer")
	}
	*j = append((*j)[:0], data...)
	return nil
}

// Value returns a copy of j as a driver value, validating the JSON first.
// An empty JSONText is "{}".
func (j JSONText) Value() (driver.Value, error) {
	if len(j) == 0 {
		return append([]byte(nil), emptyJSON...), nil
	}
	if !json.Valid(j) {
		return nil, fmt.Errorf("datatypes: JSONText holds invalid JSON: %q", []byte(j))
	}
	return append([]byte(nil), j...), nil
}

// Scan stores a copy of src in *j. No validation is done. A nil source
// (NULL) or an empty value stores "{}".
func (j *JSONText) Scan(src any) error {
	var source []byte
	switch t := src.(type) {
	case string:
		source = []byte(t)
	case []byte:
		source = t
	case nil:
		source = nil
	default:
		return fmt.Errorf("datatypes: incompatible type %T for JSONText: expected []byte/string or nil", src)
	}
	if len(source) == 0 {
		source = emptyJSON
	}
	// Copy into j's own buffer; never alias the driver's buffer or the
	// shared emptyJSON backing array.
	*j = append((*j)[:0], source...)
	return nil
}

// Unmarshal unmarshals the JSON in j to v, as in json.Unmarshal. An empty
// JSONText unmarshals as "{}" without modifying j.
func (j *JSONText) Unmarshal(v any) error {
	data := []byte(*j)
	if len(data) == 0 {
		data = emptyJSON
	}
	return json.Unmarshal(data, v)
}

// String supports pretty printing for JSONText types.
func (j JSONText) String() string {
	return string(j)
}

// Time is a wrapper around time.Time that supports scanning from string
// values. Scanning NULL zeroes it; use NullTime to preserve NULL.
type Time struct {
	time.Time
}

// Scan implements sql.Scanner, allowing scanning from string, []byte, or
// time.Time. A nil source (NULL) zeroes the time; on error it is zero.
func (t *Time) Scan(value any) error {
	t.Time = time.Time{}
	if value == nil {
		return nil
	}
	parsed, err := parseTimeScan(value)
	if err != nil {
		return err
	}
	t.Time = parsed
	return nil
}

// Value implements driver.Valuer.
func (t Time) Value() (driver.Value, error) {
	return t.Time, nil
}

// NullTime is a wrapper around time.Time that supports SQL NULL values.
// Valid is set only after a successful scan of a non-NULL value.
type NullTime struct {
	Time  time.Time
	Valid bool // Valid is true if Time is not NULL
}

// Scan implements sql.Scanner.
func (n *NullTime) Scan(value any) error {
	n.Time, n.Valid = time.Time{}, false
	if value == nil {
		return nil
	}
	parsed, err := parseTimeScan(value)
	if err != nil {
		return err
	}
	n.Time, n.Valid = parsed, true
	return nil
}

// Value implements driver.Valuer, returning nil (SQL NULL) if not Valid.
func (n NullTime) Value() (driver.Value, error) {
	if !n.Valid {
		return nil, nil
	}
	return n.Time, nil
}

func parseTimeScan(value any) (time.Time, error) {
	switch v := value.(type) {
	case time.Time:
		return v, nil
	case string:
		if parsed, err := date.Parse(v); err == nil {
			return parsed, nil
		}
		// Try parsing as Go time.Time.String() format with duplicated timezone.
		if parsed, err := time.Parse("2006-01-02 15:04:05.999999999 +0700 +0700 m=+0.000000001", v); err == nil {
			return parsed, nil
		}
		return time.Time{}, fmt.Errorf("failed to parse time string: %s", v)
	case []byte:
		return parseTimeScan(string(v))
	default:
		return time.Time{}, fmt.Errorf("unsupported Scan, storing driver.Value type %T into time", value)
	}
}

// NullJSONText represents a JSONText that may be null. Valid is set only
// after a successful scan of a non-NULL value; when Valid is false the
// embedded JSONText is "{}".
type NullJSONText struct {
	JSONText
	Valid bool // Valid is true if JSONText is not NULL
}

// Scan implements sql.Scanner.
func (n *NullJSONText) Scan(value any) error {
	n.JSONText, n.Valid = append(JSONText(nil), emptyJSON...), false
	if value == nil {
		return nil
	}
	if err := n.JSONText.Scan(value); err != nil {
		n.JSONText = append(JSONText(nil), emptyJSON...)
		return err
	}
	n.Valid = true
	return nil
}

// Value implements driver.Valuer, returning nil (SQL NULL) if not Valid.
func (n NullJSONText) Value() (driver.Value, error) {
	if !n.Valid {
		return nil, nil
	}
	return n.JSONText.Value()
}

// BitBool is an implementation of a bool for the MySQL type BIT(1).
// This type allows you to avoid wasting an entire byte for MySQL's boolean
// type TINYINT. Scanning NULL yields false.
type BitBool bool

// Value implements driver.Valuer, turning the BitBool into a bitfield
// (BIT(1)) for MySQL storage.
func (b BitBool) Value() (driver.Value, error) {
	if b {
		return []byte{1}, nil
	}
	return []byte{0}, nil
}

// Scan implements sql.Scanner, turning the bitfield incoming from MySQL
// into a BitBool. It accepts a single raw 0/1 byte, a bool, an integer 0/1,
// or boolean text; any other value (including a byte other than 0/1) is an
// error rather than a silently coerced bool. A nil source (NULL) is false.
func (b *BitBool) Scan(src any) error {
	*b = false
	switch v := src.(type) {
	case nil:
		return nil
	case bool:
		*b = BitBool(v)
		return nil
	case []byte:
		if len(v) == 1 && v[0] <= 1 {
			*b = BitBool(v[0] == 1)
			return nil
		}
		if parsed, err := strconv.ParseBool(strings.TrimSpace(string(v))); err == nil {
			*b = BitBool(parsed)
			return nil
		}
		return fmt.Errorf("datatypes: cannot scan []byte %q into BitBool", v)
	case string:
		if len(v) == 1 && v[0] <= 1 {
			*b = BitBool(v[0] == 1)
			return nil
		}
		parsed, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("datatypes: cannot scan string %q into BitBool: %w", v, err)
		}
		*b = BitBool(parsed)
		return nil
	case int64:
		if v == 0 || v == 1 {
			*b = BitBool(v == 1)
			return nil
		}
		return fmt.Errorf("datatypes: cannot scan int64 value %d into BitBool: only 0 and 1 are valid", v)
	default:
		return fmt.Errorf("datatypes: cannot scan %T into BitBool", src)
	}
}

func DetectType(value string) string {
	if _, err := strconv.ParseInt(value, 0, 64); err == nil {
		return "int"
	}
	if _, err := strconv.ParseInt(value, 0, 32); err == nil {
		return "int32"
	}
	if _, err := strconv.ParseInt(value, 0, 16); err == nil {
		return "int16"
	}
	if _, err := strconv.ParseInt(value, 0, 8); err == nil {
		return "int8"
	}
	if _, err := strconv.ParseFloat(value, 64); err == nil {
		return "float"
	}
	if _, err := strconv.ParseFloat(value, 32); err == nil {
		return "float32"
	} else if _, err := strconv.ParseBool(value); err == nil {
		return "boolean"
	} else if _, err := time.Parse("2006-01-02", value); err == nil {
		return "time"
	} else if isSlice(value) {
		return "slice"
	} else if isMap(value) {
		return "map"
	} else {
		return "unknown"
	}
}

func isSlice(value string) bool {
	// Very basic check for slice format
	return len(value) > 2 && value[0] == '[' && value[len(value)-1] == ']'
}

func isMap(value string) bool {
	// Very basic check for map format
	return len(value) > 2 && value[0] == '{' && value[len(value)-1] == '}'
}
