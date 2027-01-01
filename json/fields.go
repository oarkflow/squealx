package json

import (
	"reflect"
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// structField is one JSON-visible field of a struct after embedding,
// shadowing and tag rules have been applied (same rules as encoding/json).
type structField struct {
	name      string
	tagged    bool         // name came from a json tag
	index     []int        // path through embedded structs
	typ       reflect.Type // declared type of the field
	ft        reflect.Type // typ with one unnamed pointer level removed
	omitEmpty bool
	omitZero  bool
	quoted    bool // ",string" on a bool, number or string field
}

var structFieldsCache sync.Map // reflect.Type -> []structField

func cachedStructFields(t reflect.Type) []structField {
	if f, ok := structFieldsCache.Load(t); ok {
		return f.([]structField)
	}
	f, _ := structFieldsCache.LoadOrStore(t, typeFields(t))
	return f.([]structField)
}

func tagHas(opts, name string) bool {
	for opts != "" {
		var o string
		o, opts, _ = strings.Cut(opts, ",")
		if o == name {
			return true
		}
	}
	return false
}

func isValidTag(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		switch {
		case strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", c):
		case !unicode.IsLetter(c) && !unicode.IsDigit(c):
			return false
		}
	}
	return true
}

// typeFields returns the fields of struct type t that JSON sees, applying
// encoding/json's rules: the shallowest field wins, a tagged field beats an
// untagged one at the same depth, and unresolved conflicts drop all candidates.
func typeFields(t reflect.Type) []structField {
	current := []structField{}
	next := []structField{{typ: t, ft: t}}
	var count, nextCount map[reflect.Type]int
	visited := map[reflect.Type]bool{}
	var fields []structField

	for len(next) > 0 {
		current, next = next, current[:0]
		count, nextCount = nextCount, map[reflect.Type]int{}
		for _, f := range current {
			if visited[f.ft] {
				continue
			}
			visited[f.ft] = true
			for i := 0; i < f.ft.NumField(); i++ {
				sf := f.ft.Field(i)
				if sf.Anonymous {
					et := sf.Type
					if et.Kind() == reflect.Pointer {
						et = et.Elem()
					}
					if !sf.IsExported() && et.Kind() != reflect.Struct {
						continue
					}
				} else if !sf.IsExported() {
					continue
				}
				tag := sf.Tag.Get("json")
				if tag == "-" {
					continue
				}
				name, opts, _ := strings.Cut(tag, ",")
				if !isValidTag(name) {
					name = ""
				}
				index := make([]int, len(f.index)+1)
				copy(index, f.index)
				index[len(f.index)] = i

				ft := sf.Type
				if ft.Name() == "" && ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				quoted := false
				if tagHas(opts, "string") {
					switch ft.Kind() {
					case reflect.Bool,
						reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
						reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
						reflect.Float32, reflect.Float64, reflect.String:
						quoted = true
					}
				}
				if name != "" || !sf.Anonymous || ft.Kind() != reflect.Struct {
					tagged := name != ""
					if name == "" {
						name = sf.Name
					}
					fields = append(fields, structField{
						name: name, tagged: tagged, index: index, typ: sf.Type, ft: ft,
						omitEmpty: tagHas(opts, "omitempty"), omitZero: tagHas(opts, "omitzero"), quoted: quoted,
					})
					if count[f.ft] > 1 {
						// Multiple instances of the embedding type: add a duplicate so
						// the dominance pass sees the conflict.
						fields = append(fields, fields[len(fields)-1])
					}
					continue
				}
				nextCount[ft]++
				if nextCount[ft] == 1 {
					next = append(next, structField{name: ft.Name(), index: index, typ: ft, ft: ft})
				}
			}
		}
	}

	sort.Slice(fields, func(i, j int) bool {
		x := fields
		if x[i].name != x[j].name {
			return x[i].name < x[j].name
		}
		if len(x[i].index) != len(x[j].index) {
			return len(x[i].index) < len(x[j].index)
		}
		if x[i].tagged != x[j].tagged {
			return x[i].tagged
		}
		return indexLess(x[i].index, x[j].index)
	})

	out := fields[:0]
	for advance, i := 0, 0; i < len(fields); i += advance {
		fi := fields[i]
		for advance = 1; i+advance < len(fields); advance++ {
			if fields[i+advance].name != fi.name {
				break
			}
		}
		if advance == 1 {
			out = append(out, fi)
			continue
		}
		group := fields[i : i+advance]
		if len(group[0].index) == len(group[1].index) && group[0].tagged == group[1].tagged {
			continue // unresolved conflict: drop all
		}
		out = append(out, group[0])
	}
	fields = out
	sort.Slice(fields, func(i, j int) bool { return indexLess(fields[i].index, fields[j].index) })
	return fields
}

func indexLess(a, b []int) bool {
	for k, xv := range a {
		if k >= len(b) {
			return false
		}
		if xv != b[k] {
			return xv < b[k]
		}
	}
	return len(a) < len(b)
}

// fieldAccess converts a field index path into an offset from the struct base
// plus, when the path crosses an embedded pointer, the dereference steps.
func fieldAccess(t reflect.Type, index []int) (off uintptr, steps []ptrStep, hasPtr bool) {
	for k, idx := range index {
		sf := t.Field(idx)
		off += sf.Offset
		if k == len(index)-1 {
			if hasPtr {
				steps = append(steps, ptrStep{offset: off})
			}
			return
		}
		if sf.Type.Kind() == reflect.Pointer {
			steps = append(steps, ptrStep{offset: off, deref: true, elemType: sf.Type.Elem()})
			off = 0
			hasPtr = true
			t = sf.Type.Elem()
		} else {
			t = sf.Type
		}
	}
	return
}

// foldKey maps a field name to a canonical case-folded form, equal for names
// that unicode.SimpleFold considers equivalent (as encoding/json does).
func foldKey(s string) string {
	ascii, upper := true, true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			ascii = false
			break
		}
		if 'a' <= c && c <= 'z' {
			upper = false
		}
	}
	if ascii {
		if upper {
			return s
		}
		return strings.ToUpper(s)
	}
	var b strings.Builder
	for _, r := range s {
		m := r
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f < m {
				m = f
			}
		}
		b.WriteRune(m)
	}
	return b.String()
}
