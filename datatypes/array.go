package datatypes

import (
	"database/sql/driver"
	"github.com/oarkflow/squealx/json"
)

// Array[T] is a slice stored as a JSON array. NULL handling: a nil Array
// is SQL NULL (Value returns nil) and scanning NULL sets the Array to nil.
// Scanning a JSON "null" also yields nil.
type Array[T any] []T

// Scan implements sql.Scanner. The source must be JSON text ([]byte or
// string), an already-decoded value that JSON-marshals to an array, or nil
// (NULL). Anything else is an error; the Array is reset to nil on failure
// so no stale row survives.
func (s *Array[T]) Scan(val any) error {
	*s = nil
	if val == nil {
		return nil
	}
	if err := decodeJSONScan(val, s); err != nil {
		*s = nil
		return err
	}
	return nil
}

// Value implements driver.Valuer, returning the JSON encoding, or nil for a
// nil Array (SQL NULL).
func (s Array[T]) Value() (driver.Value, error) {
	if s == nil {
		return nil, nil
	}
	return json.Marshal(s)
}
