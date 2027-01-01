// Package reflectx implements extensions to the standard reflect lib suitable
// for implementing marshalling and unmarshalling packages.  The main Mapper type
// allows for Go-compatible named attribute access, including accessing embedded
// struct attributes and the ability to use  functions and struct tags to
// customize field names.
package reflectx

import (
	"database/sql"
	"fmt"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/squealx/json"

	"github.com/oarkflow/date"

	"github.com/oarkflow/squealx/utils/xstrings"
)

// A FieldInfo is metadata for a struct field.
type FieldInfo struct {
	Index    []int
	Path     string
	Field    reflect.StructField
	Zero     reflect.Value
	Name     string
	Options  map[string]string
	Embedded bool
	Children []*FieldInfo
	Parent   *FieldInfo
}

// A StructMap is an index of field metadata for a struct.
type StructMap struct {
	Tree  *FieldInfo
	Index []*FieldInfo
	Paths map[string]*FieldInfo
	Names map[string]*FieldInfo
}

// GetByPath returns a *FieldInfo for a given string path.
func (f StructMap) GetByPath(path string) *FieldInfo {
	return f.Paths[path]
}

// GetByTraversal returns a *FieldInfo for a given integer path.  It is
// analogous to reflect.FieldByIndex, but using the cached traversal
// rather than re-executing the reflect machinery each time.
func (f StructMap) GetByTraversal(index []int) *FieldInfo {
	if len(index) == 0 {
		return nil
	}

	tree := f.Tree
	for _, i := range index {
		if i >= len(tree.Children) || tree.Children[i] == nil {
			return nil
		}
		tree = tree.Children[i]
	}
	return tree
}

// Mapper is a general purpose mapper of names to struct fields.  A Mapper
// behaves like most marshallers in the standard library, obeying a field tag
// for name mapping but also providing a basic transform function.
type Mapper struct {
	cache      map[reflect.Type]*StructMap
	tagName    string
	tagMapFunc func(string) string
	mapFunc    func(string) string
	mutex      sync.RWMutex
	mapBytes   int // estimated bytes retained by type mappings; guarded by mutex

	tcache sync.Map // traversalKey -> *traversalEntry
	tcount atomic.Int32
	tmu    sync.Mutex // serializes traversal cache admission and reset
	tbytes int        // estimated bytes retained by traversal entries; guarded by tmu
}

// maxCachedStructTypes bounds mappings retained for dynamically generated
// reflect.StructOf types. Clearing this cache does not invalidate mappings
// already returned to callers.
const maxCachedStructTypes = 1024
const maxCachedStructMapFields = 512
const maxCachedStructMapPathBytes = 16 << 10
const maxCachedStructMapIndexes = 4096
const maxCachedStructMapBytes = 8 << 20

// NewMapper returns a new mapper using the tagName as its struct field tag.
// If tagName is the empty string, it is ignored.
func NewMapper(tagName string) *Mapper {
	return &Mapper{
		cache:   make(map[reflect.Type]*StructMap),
		tagName: tagName,
	}
}

// NewMapperTagFunc returns a new mapper which contains a mapper for field names
// AND a mapper for tag values.  This is useful for tags like json which can
// have values like "name,omitempty".
func NewMapperTagFunc(tagName string, mapFunc, tagMapFunc func(string) string) *Mapper {
	return &Mapper{
		cache:      make(map[reflect.Type]*StructMap),
		tagName:    tagName,
		mapFunc:    mapFunc,
		tagMapFunc: tagMapFunc,
	}
}

// NewMapperFunc returns a new mapper which optionally obeys a field tag and
// a struct field name mapper func given by f.  Tags will take precedence, but
// for any other field, the mapped name will be f(field.Name)
func NewMapperFunc(tagName string, f func(string) string) *Mapper {
	return &Mapper{
		cache:   make(map[reflect.Type]*StructMap),
		tagName: tagName,
		mapFunc: f,
	}
}

// TypeMap returns a mapping of field strings to int slices representing
// the traversal down the struct to reach the field. Its cache is bounded so
// dynamically generated struct types cannot accumulate indefinitely.
func (m *Mapper) TypeMap(t reflect.Type) *StructMap {
	m.mutex.RLock()
	mapping, ok := m.cache[t]
	m.mutex.RUnlock()
	if ok {
		return mapping
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	if mapping, ok = m.cache[t]; ok {
		return mapping
	}
	mapping = getMapping(t, m.tagName, m.mapFunc, m.tagMapFunc)
	mappingBytes, cacheable := structMapCacheSize(mapping)
	if !cacheable {
		return mapping
	}
	if len(m.cache) >= maxCachedStructTypes || m.mapBytes+mappingBytes > maxCachedStructMapBytes {
		clear(m.cache)
		m.mapBytes = 0
	}
	m.cache[t] = mapping
	m.mapBytes += mappingBytes
	return mapping
}

// structMapCacheSize estimates retained mapping metadata and rejects a single
// wide or deeply nested type that would be disproportionate to the cache.
func structMapCacheSize(mapping *StructMap) (int, bool) {
	if mapping == nil || mapping.Tree == nil {
		return 0, true
	}
	stack := []*FieldInfo{mapping.Tree}
	fields, pathBytes, indexes := 0, 0, 0
	for len(stack) > 0 {
		last := len(stack) - 1
		field := stack[last]
		stack = stack[:last]
		if field == nil {
			continue
		}
		fields += len(field.Children)
		pathBytes += len(field.Name) + len(field.Path)
		indexes += len(field.Index)
		if fields > maxCachedStructMapFields || pathBytes > maxCachedStructMapPathBytes || indexes > maxCachedStructMapIndexes {
			return 0, false
		}
		stack = append(stack, field.Children...)
	}
	// FieldInfo nodes, map buckets, child pointers, and traversal indexes cost
	// more than their string data alone. The fixed per-field weight is a
	// conservative estimate used only for cache admission.
	size := fields*256 + pathBytes*2 + indexes*8
	return size, size <= maxCachedStructMapBytes
}

// FieldMap returns the mapper's mapping of field names to reflect values.  Panics
// if v's Kind is not Struct, or v is not Indirectable to a struct kind.
func (m *Mapper) FieldMap(v reflect.Value) map[string]reflect.Value {
	v = reflect.Indirect(v)
	mustBe(v, reflect.Struct)

	r := map[string]reflect.Value{}
	tm := m.TypeMap(v.Type())
	for tagName, fi := range tm.Names {
		r[tagName] = FieldByIndexes(v, fi.Index)
	}
	return r
}

// FieldByName returns a field by its mapped name as a reflect.Value.
// Panics if v's Kind is not Struct or v is not Indirectable to a struct Kind.
// Returns zero Value if the name is not found.
func (m *Mapper) FieldByName(v reflect.Value, name string) reflect.Value {
	v = reflect.Indirect(v)
	mustBe(v, reflect.Struct)

	tm := m.TypeMap(v.Type())
	fi, ok := tm.Names[name]
	if !ok {
		return v
	}
	return FieldByIndexes(v, fi.Index)
}

// FieldsByName returns a slice of values corresponding to the slice of names
// for the value.  Panics if v's Kind is not Struct or v is not Indirectable
// to a struct Kind.  Returns zero Value for each name not found.
func (m *Mapper) FieldsByName(v reflect.Value, names []string) []reflect.Value {
	v = reflect.Indirect(v)
	mustBe(v, reflect.Struct)

	tm := m.TypeMap(v.Type())
	vals := make([]reflect.Value, 0, len(names))
	for _, name := range names {
		fi, ok := tm.Names[name]
		if !ok {
			vals = append(vals, *new(reflect.Value))
		} else {
			vals = append(vals, FieldByIndexes(v, fi.Index))
		}
	}
	return vals
}

// TraversalsByName returns a slice of int slices which represent the struct
// traversals for each mapped name.  Panics if t is not a struct or Indirectable
// to a struct.  Returns empty int slice for each name not found.
func (m *Mapper) TraversalsByName(t reflect.Type, names []string) [][]int {
	r := make([][]int, 0, len(names))
	m.TraversalsByNameFunc(t, names, func(_ int, i []int) error {
		if i == nil {
			r = append(r, []int{})
		} else {
			r = append(r, i)
		}

		return nil
	})
	return r
}

type traversalKey struct {
	t reflect.Type
	h uint64
}

type traversalEntry struct {
	names  []string
	fields [][]int
	size   int
}

// maxCachedTraversals bounds the traversal cache; when reached the cache is
// reset so unbounded distinct column sets cannot grow memory.
const maxCachedTraversals = 1024
const maxCachedTraversalColumns = 512
const maxCachedTraversalNameBytes = 16 << 10
const maxCachedTraversalIndexes = 4096
const maxCachedTraversalBytes = 4 << 20

// estimateTraversalEntryBytes conservatively accounts for copied column-name
// bytes and per-column slice headers retained by one traversal cache entry.
func estimateTraversalEntryBytes(columns, nameBytes int) int {
	return nameBytes + columns*40 + 128
}

// TraversalsByNameCached is TraversalsByName with a per-mapper cache keyed by
// type and column list, so repeated scans of the same shape do not allocate
// or take the mapper lock. The returned slices are shared and must be treated
// as read-only. Very wide shapes and shapes that exceed per-entry or aggregate
// cache budgets are resolved without memoization.
func (m *Mapper) TraversalsByNameCached(t reflect.Type, names []string) [][]int {
	if len(names) > maxCachedTraversalColumns {
		return m.TraversalsByName(t, names)
	}
	h := uint64(14695981039346656037)
	nameBytes := 0
	for _, n := range names {
		nameBytes += len(n)
		if nameBytes > maxCachedTraversalNameBytes {
			return m.TraversalsByName(t, names)
		}
		for i := 0; i < len(n); i++ {
			h ^= uint64(n[i])
			h *= 1099511628211
		}
		h ^= 0xff
		h *= 1099511628211
	}
	key := traversalKey{t: t, h: h}
	if v, ok := m.tcache.Load(key); ok {
		e := v.(*traversalEntry)
		if len(e.names) == len(names) {
			same := true
			for i := range names {
				if e.names[i] != names[i] {
					same = false
					break
				}
			}
			if same {
				return e.fields
			}
		}
	}
	fields := m.TraversalsByName(t, names)
	indexCount := 0
	for _, field := range fields {
		indexCount += len(field)
		if indexCount > maxCachedTraversalIndexes {
			return fields
		}
	}
	entrySize := estimateTraversalEntryBytes(len(names), nameBytes)
	if entrySize > maxCachedTraversalBytes {
		return fields
	}
	m.tmu.Lock()
	defer m.tmu.Unlock()
	// Another goroutine may have populated the same hash while the traversal
	// was being computed. Recheck the full column list before admitting it.
	if v, ok := m.tcache.Load(key); ok {
		e := v.(*traversalEntry)
		if len(e.names) == len(names) {
			same := true
			for i := range names {
				if e.names[i] != names[i] {
					same = false
					break
				}
			}
			if same {
				return e.fields
			}
		}
	}
	// A hash collision with different names replaces the old entry. Remove its
	// weight before checking admission so both counters stay exact.
	if v, ok := m.tcache.Load(key); ok {
		existing := v.(*traversalEntry)
		m.tcache.Delete(key)
		m.tcount.Add(-1)
		m.tbytes -= existing.size
	}
	if m.tcount.Load() >= maxCachedTraversals || m.tbytes+entrySize > maxCachedTraversalBytes {
		m.tcache.Range(func(k, _ any) bool { m.tcache.Delete(k); return true })
		m.tcount.Store(0)
		m.tbytes = 0
	}
	m.tcache.Store(key, &traversalEntry{names: append([]string(nil), names...), fields: fields, size: entrySize})
	m.tcount.Add(1)
	m.tbytes += entrySize
	return fields
}

// TraversalsByNameFunc traverses the mapped names and calls fn with the index of
// each name and the struct traversal represented by that name. Panics if t is not
// a struct or Indirectable to a struct. Returns the first error returned by fn or nil.
func (m *Mapper) TraversalsByNameFunc(t reflect.Type, names []string, fn func(int, []int) error) error {
	t = Deref(t)
	mustBe(t, reflect.Struct)
	tm := m.TypeMap(t)
	for i, name := range names {
		fi, ok := tm.Names[name]
		if !ok {
			if err := fn(i, nil); err != nil {
				return err
			}
		} else {
			if err := fn(i, fi.Index); err != nil {
				return err
			}
		}
	}
	return nil
}

// ObjectContext provides a single layer to abstract away
// nested struct scanning functionality
type ObjectContext struct {
	value reflect.Value
}

func NewObjectContext() *ObjectContext {
	return &ObjectContext{}
}

// NewRow updates the object reference.
// This ensures all columns point to the same object
func (o *ObjectContext) NewRow(value reflect.Value) {
	o.value = value
}

// FieldForIndexes returns the value for address. If the address is a nested struct,
// a nestedFieldScanner is returned instead of the standard value reference
func (o *ObjectContext) FieldForIndexes(indexes []int) reflect.Value {
	if len(indexes) == 1 {
		val := FieldByIndexes(o.value, indexes)
		return val
	}

	obj := &nestedFieldScanner{
		parent:  o,
		indexes: indexes,
	}

	v := reflect.ValueOf(obj).Elem()
	return v
}

// nestedFieldScanner will only forward the Scan to the nested value if
// the database value is not nil.
type nestedFieldScanner struct {
	parent  *ObjectContext
	indexes []int
}

// Scan implements sql.Scanner.
// This method largely mirrors the sql.convertAssign() method with some minor changes
func (o *nestedFieldScanner) Scan(src any) error {
	if src == nil {
		return nil
	}

	dv := FieldByIndexes(o.parent.value, o.indexes)
	// Dereference pointer fields to avoid double pointers **T
	if dv.Kind() == reflect.Pointer {
		dv.Set(reflect.New(dv.Type().Elem()))
		dv = dv.Elem()
	}
	iface := dv.Addr().Interface()

	if scan, ok := iface.(sql.Scanner); ok {
		return scan.Scan(src)
	}

	sv := reflect.ValueOf(src)

	// below is taken from https://cs.opensource.google/go/go/+/refs/tags/go1.19.5:src/database/sql/convert.go
	// with a few minor edits

	if sv.IsValid() && sv.Type().AssignableTo(dv.Type()) {
		switch b := src.(type) {
		case []byte:
			dv.Set(reflect.ValueOf(bytesClone(b)))
		default:
			dv.Set(sv)
		}

		return nil
	}

	if dv.Kind() == sv.Kind() && sv.Type().ConvertibleTo(dv.Type()) {
		dv.Set(sv.Convert(dv.Type()))
		return nil
	}

	// The following conversions use a string value as an intermediate representation
	// to convert between various numeric types.
	//
	// This also allows scanning into user defined types such as "type Int int64".
	// For symmetry, also check for string destination types.
	switch dv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		s := asString(src)
		i64, err := strconv.ParseInt(s, 10, dv.Type().Bits())
		if err != nil {
			err = strconvErr(err)
			return fmt.Errorf("converting driver.Value type %T (%q) to a %s: %v", src, s, dv.Kind(), err)
		}
		dv.SetInt(i64)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		s := asString(src)
		u64, err := strconv.ParseUint(s, 10, dv.Type().Bits())
		if err != nil {
			err = strconvErr(err)
			return fmt.Errorf("converting driver.Value type %T (%q) to a %s: %v", src, s, dv.Kind(), err)
		}
		dv.SetUint(u64)
		return nil
	case reflect.Float32, reflect.Float64:
		s := asString(src)
		f64, err := strconv.ParseFloat(s, dv.Type().Bits())
		if err != nil {
			err = strconvErr(err)
			return fmt.Errorf("converting driver.Value type %T (%q) to a %s: %v", src, s, dv.Kind(), err)
		}
		dv.SetFloat(f64)
		return nil
	case reflect.Bool:
		s := asString(src)
		b, err := strconv.ParseBool(s)
		if err != nil {
			return fmt.Errorf("converting driver.Value type %T (%q) to a bool: %v", src, s, err)
		}
		dv.SetBool(b)
		return nil
	case reflect.String:
		switch v := src.(type) {
		case string:
			dv.SetString(v)
			return nil
		case []byte:
			dv.SetString(string(v))
			return nil
		default:
			// Numeric/bool/time sources format as text, never rune-convert.
			dv.SetString(asString(src))
			return nil
		}
	}

	// Try JSON unmarshaling for complex types
	if dv.CanSet() {
		var jsonData []byte
		switch s := src.(type) {
		case []byte:
			jsonData = s
		case string:
			jsonData = []byte(s)
		default:
			// Non-text sources are not JSON text; %v formatting would
			// silently invent a document. Fall through to the error.
		}
		if len(jsonData) > 0 {
			// Special handling for time.Time
			if dv.Type() == timeType {
				s := strings.TrimSpace(string(jsonData))
				s = strings.Trim(s, "\"")
				if parsed, err := parseFlexibleTime(s); err == nil {
					dv.Set(reflect.ValueOf(parsed))
					return nil
				}
				// If not parsed as time, try JSON unmarshaling
				if err := json.Unmarshal(jsonData, iface); err == nil {
					return nil
				}
			} else {
				if err := json.Unmarshal(jsonData, iface); err == nil {
					return nil
				}
			}
		}
	}

	if err := assignFromStringLikeValue(dv, src); err == nil {
		return nil
	}

	return fmt.Errorf("don't know how to parse type %T -> %T", src, iface)
}

// returns internal conversion error if available
// taken from https://cs.opensource.google/go/go/+/refs/tags/go1.19.5:src/database/sql/convert.go
func strconvErr(err error) error {
	if ne, ok := err.(*strconv.NumError); ok {
		return ne.Err
	}
	return err
}

// converts value to it's string value
// taken from https://cs.opensource.google/go/go/+/refs/tags/go1.19.5:src/database/sql/convert.go
func asString(src any) string {
	switch v := src.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	}
	rv := reflect.ValueOf(src)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10)
	case reflect.Float64:
		return strconv.FormatFloat(rv.Float(), 'g', -1, 64)
	case reflect.Float32:
		return strconv.FormatFloat(rv.Float(), 'g', -1, 32)
	case reflect.Bool:
		return strconv.FormatBool(rv.Bool())
	}
	return fmt.Sprintf("%v", src)
}

var timeType = reflect.TypeOf(time.Time{})

func assignFromStringLikeValue(dest reflect.Value, src any) error {
	if !dest.CanSet() {
		return fmt.Errorf("destination is not settable")
	}
	switch v := src.(type) {
	case string:
		return assignFromStringValue(dest, v)
	case []byte:
		return assignFromStringValue(dest, string(v))
	case fmt.Stringer:
		return assignFromStringValue(dest, v.String())
	default:
		return fmt.Errorf("source is not string-like")
	}
}

func assignFromStringValue(dest reflect.Value, s string) error {
	// v0.1.0 strict scan: "" and "null" are data, not NULL. Only an actual
	// nil source zeroes a destination. String destinations keep the exact
	// value (no trimming).
	if dest.Kind() == reflect.String {
		dest.SetString(s)
		return nil
	}
	s = strings.TrimSpace(s)
	switch dest.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		i64, err := strconv.ParseInt(s, 10, dest.Type().Bits())
		if err != nil {
			return err
		}
		dest.SetInt(i64)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		u64, err := strconv.ParseUint(s, 10, dest.Type().Bits())
		if err != nil {
			return err
		}
		dest.SetUint(u64)
		return nil
	case reflect.Float32, reflect.Float64:
		f64, err := strconv.ParseFloat(s, dest.Type().Bits())
		if err != nil {
			return err
		}
		dest.SetFloat(f64)
		return nil
	case reflect.Bool:
		b, err := strconv.ParseBool(s)
		if err != nil {
			return err
		}
		dest.SetBool(b)
		return nil
	case reflect.Slice:
		if dest.Type().Elem().Kind() == reflect.Uint8 {
			b := []byte(s)
			val := reflect.ValueOf(b)
			if val.Type() != dest.Type() && val.Type().ConvertibleTo(dest.Type()) {
				val = val.Convert(dest.Type())
			}
			dest.Set(val)
			return nil
		}
	case reflect.Interface:
		if dest.NumMethod() == 0 {
			dest.Set(reflect.ValueOf(s))
			return nil
		}
	}
	if dest.Type() == timeType {
		tm, err := parseFlexibleTime(s)
		if err != nil {
			return err
		}
		dest.Set(reflect.ValueOf(tm))
		return nil
	}
	return fmt.Errorf("unsupported destination kind %s", dest.Kind())
}

func parseFlexibleTime(s string) (time.Time, error) {
	if parsed, err := date.Parse(s); err == nil {
		return parsed, nil
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999999 +0700 +0700 m=+0.000000001",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, s); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported time format %q", s)
}

// bytesClone returns a copy of b[:len(b)].
// The result may have additional unused capacity.
// Clone(nil) returns nil.
//
// bytesClone is a mirror of bytes.Clone while our go.mod is on an older version
func bytesClone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte{}, b...)
}

// FieldByIndexes returns a value for the field given by the struct traversal
// for the given value.
func FieldByIndexes(v reflect.Value, indexes []int) reflect.Value {
	for _, i := range indexes {
		v = reflect.Indirect(v).Field(i)
		// if this is a pointer and it's nil, allocate a new value and set it
		if v.Kind() == reflect.Ptr && v.IsNil() {
			alloc := reflect.New(Deref(v.Type()))
			v.Set(alloc)
		}
		if v.Kind() == reflect.Map && v.IsNil() {
			v.Set(reflect.MakeMap(v.Type()))
		}
	}
	return v
}

// FieldByIndexesReadOnly returns a value for a particular struct traversal,
// but is not concerned with allocating nil pointers because the value is
// going to be used for reading and not setting.
func FieldByIndexesReadOnly(v reflect.Value, indexes []int) reflect.Value {
	for _, i := range indexes {
		v = reflect.Indirect(v).Field(i)
	}
	return v
}

// Deref is Indirect for reflect.Types
func Deref(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t
}

// -- helpers & utilities --

type kinder interface {
	Kind() reflect.Kind
}

// mustBe checks a value against a kind, panicing with a reflect.ValueError
// if the kind isn't that which is required.
func mustBe(v kinder, expected reflect.Kind) {
	if k := v.Kind(); k != expected {
		panic(&reflect.ValueError{Method: methodName(), Kind: k})
	}
}

// methodName returns the caller of the function calling methodName
func methodName() string {
	pc, _, _, _ := runtime.Caller(2)
	f := runtime.FuncForPC(pc)
	if f == nil {
		return "unknown method"
	}
	return f.Name()
}

type typeQueue struct {
	t  reflect.Type
	fi *FieldInfo
	pp string // Parent path
}

// A copying append that creates a new slice each time.
func apnd(is []int, i int) []int {
	x := make([]int, len(is)+1)
	copy(x, is)
	x[len(x)-1] = i
	return x
}

type mapf func(string) string

// parseName parses the tag and the target name for the given field using
// the tagName (eg 'json' for `json:"foo"` tags), mapFunc for mapping the
// field's name to a target name, and tagMapFunc for mapping the tag to
// a target name.
func parseName(field reflect.StructField, tagName string, mapFunc, tagMapFunc mapf) (tag, fieldName string) {
	// first, set the fieldName to the field's name
	fieldName = field.Name
	// if a mapFunc is set, use that to override the fieldName
	if mapFunc != nil {
		fieldName = mapFunc(fieldName)
	}

	// if there's no tag to look for, return the field name
	if tagName == "" {
		return "", xstrings.ToSnakeCase(fieldName)
	}

	// if this tag is not set using the normal convention in the tag,
	// then return the fieldname..  this check is done because according
	// to the reflect documentation:
	//    If the tag does not have the conventional format,
	//    the value returned by Get is unspecified.
	// which doesn't sound great.
	if !strings.Contains(string(field.Tag), tagName+":") {
		return "", fieldName
	}

	// at this point we're fairly sure that we have a tag, so lets pull it out
	tag = field.Tag.Get(tagName)

	// if we have a mapper function, call it on the whole tag
	// XXX: this is a change from the old version, which pulled out the name
	// before the tagMapFunc could be run, but I think this is the right way
	if tagMapFunc != nil {
		tag = tagMapFunc(tag)
	}

	// finally, split the options from the name
	parts := strings.Split(tag, ",")
	fieldName = parts[0]

	return tag, fieldName
}

// parseOptions parses options out of a tag string, skipping the name
func parseOptions(tag string) map[string]string {
	parts := strings.Split(tag, ",")
	options := make(map[string]string, len(parts))
	if len(parts) > 1 {
		for _, opt := range parts[1:] {
			// short circuit potentially expensive split op
			if strings.Contains(opt, "=") {
				kv := strings.Split(opt, "=")
				options[kv[0]] = kv[1]
				continue
			}
			options[opt] = ""
		}
	}
	return options
}

// getMapping returns a mapping for the t type, using the tagName, mapFunc and
// tagMapFunc to determine the canonical names of fields.
func getMapping(t reflect.Type, tagName string, mapFunc, tagMapFunc mapf) *StructMap {
	m := []*FieldInfo{}

	root := &FieldInfo{}
	queue := []typeQueue{}
	queue = append(queue, typeQueue{Deref(t), root, ""})

QueueLoop:
	for len(queue) != 0 {
		// pop the first item off of the queue
		tq := queue[0]
		queue = queue[1:]

		// ignore recursive field
		for p := tq.fi.Parent; p != nil; p = p.Parent {
			if tq.fi.Field.Type == p.Field.Type {
				continue QueueLoop
			}
		}

		nChildren := 0
		if tq.t.Kind() == reflect.Struct {
			nChildren = tq.t.NumField()
		}
		tq.fi.Children = make([]*FieldInfo, nChildren)

		// iterate through all of its fields
		for fieldPos := 0; fieldPos < nChildren; fieldPos++ {

			f := tq.t.Field(fieldPos)

			// parse the tag and the target name using the mapping options for this field
			tag, name := parseName(f, tagName, mapFunc, tagMapFunc)

			// if the name is "-", disabled via a tag, skip it
			if name == "-" {
				continue
			}

			fi := FieldInfo{
				Field:   f,
				Name:    name,
				Zero:    reflect.New(f.Type).Elem(),
				Options: parseOptions(tag),
			}

			// if the path is empty this path is just the name
			if tq.pp == "" {
				fi.Path = fi.Name
			} else {
				fi.Path = tq.pp + "." + fi.Name
			}

			// skip unexported fields
			if len(f.PkgPath) != 0 && !f.Anonymous {
				continue
			}

			// bfs search of anonymous embedded structs
			if f.Anonymous {
				pp := tq.pp
				if tag != "" {
					pp = fi.Path
				}

				fi.Embedded = true
				fi.Index = apnd(tq.fi.Index, fieldPos)
				nChildren := 0
				ft := Deref(f.Type)
				if ft.Kind() == reflect.Struct {
					nChildren = ft.NumField()
				}
				fi.Children = make([]*FieldInfo, nChildren)
				queue = append(queue, typeQueue{Deref(f.Type), &fi, pp})
			} else if fi.Zero.Kind() == reflect.Struct || (fi.Zero.Kind() == reflect.Ptr && fi.Zero.Type().Elem().Kind() == reflect.Struct) {
				fi.Index = apnd(tq.fi.Index, fieldPos)
				fi.Children = make([]*FieldInfo, Deref(f.Type).NumField())
				queue = append(queue, typeQueue{Deref(f.Type), &fi, fi.Path})
			}

			fi.Index = apnd(tq.fi.Index, fieldPos)
			fi.Parent = tq.fi
			tq.fi.Children[fieldPos] = &fi
			m = append(m, &fi)
		}
	}

	flds := &StructMap{Index: m, Tree: root, Paths: map[string]*FieldInfo{}, Names: map[string]*FieldInfo{}}
	for _, fi := range flds.Index {
		// check if nothing has already been pushed with the same path
		// sometimes you can choose to override a type using embedded struct
		fld, ok := flds.Paths[fi.Path]
		if !ok || fld.Embedded {
			flds.Paths[fi.Path] = fi
			if fi.Name != "" && !fi.Embedded {
				flds.Names[fi.Path] = fi
			}
		}
	}

	return flds
}
