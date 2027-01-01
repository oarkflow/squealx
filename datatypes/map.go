package datatypes

import (
	"database/sql/driver"
	"github.com/oarkflow/squealx/json"
)

// Map[K, V] is a map stored as a JSON object. NULL handling: a nil Map is
// SQL NULL (Value returns nil) and scanning NULL sets the Map to nil.
// Scanning a JSON "null" also yields nil.
type Map[K comparable, V any] map[K]V

// Scan implements sql.Scanner. The source must be JSON text ([]byte or
// string), an already-decoded value that JSON-marshals to an object, or nil
// (NULL). Anything else is an error; the Map is reset to nil on failure so
// no stale row survives.
func (s *Map[K, V]) Scan(val any) error {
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
// nil Map (SQL NULL).
func (s Map[K, V]) Value() (driver.Value, error) {
	if s == nil {
		return nil, nil
	}
	return json.Marshal(s)
}
