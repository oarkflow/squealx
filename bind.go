package squealx

import (
	"bytes"
	"database/sql/driver"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/oarkflow/squealx/reflectx"
)

// Bindvar types supported by Rebind, BindMap and BindStruct.
const (
	UNKNOWN = iota
	QUESTION
	DOLLAR
	NAMED
	AT
)

var defaultBinds = map[int][]string{
	DOLLAR:   {"postgres", "pgx", "pgx/v4", "pgx/v5", "pq-timeouts", "cloudsqlpostgres", "ql", "nrpostgres", "cockroach"},
	QUESTION: {"mysql", "sqlite3", "nrmysql", "nrsqlite3", "mariadb", "sqlite"},
	NAMED:    {"oci8", "ora", "goracle", "godror"},
	AT:       {"sql-server", "sqlserver", "mssql", "ms-sql"},
}

var binds sync.Map

func init() {
	for bind, drivers := range defaultBinds {
		for _, driver := range drivers {
			BindDriver(driver, bind)
		}
	}
}

// BindType returns the bindtype for a given database given a drivername.
func BindType(driverName string) int {
	itype, ok := binds.Load(driverName)
	if !ok {
		return UNKNOWN
	}
	return itype.(int)
}

// BindDriver sets the BindType for driverName to bindType.
func BindDriver(driverName string, bindType int) {
	binds.Store(driverName, bindType)
}

// Rebind a query from the default bindtype (QUESTION) to the target bindtype.
//
// Only real bind markers are rewritten: '?' inside string literals, quoted
// identifiers, comments and dollar-quoted bodies is preserved, as are the
// PostgreSQL JSON operators ?|, ?&, @? and data ? 'key'. A doubled ?? is an
// escaped literal question mark and collapses to a single ?.
func Rebind(bindType int, query string) string {
	switch bindType {
	case QUESTION, UNKNOWN:
		return query
	}
	if !strings.Contains(query, "?") {
		return query
	}
	// Fast path: no literals/comments/identifiers to skip, so a single
	// byte scan suffices. The operator checks still apply.
	if !strings.ContainsAny(query, "'\"`[#/$") && !strings.Contains(query, "--") {
		return rebindScan(bindType, query, false)
	}
	return rebindScan(bindType, query, true)
}

// rebindScan rewrites bind markers in one pass. In slow mode it skips
// literals, quoted identifiers, comments and dollar-quoted bodies.
func rebindScan(bindType int, query string, slow bool) string {
	rqb := make([]byte, 0, len(query)+10)
	j := 0
	writeMarker := func() {
		j++
		switch bindType {
		case DOLLAR:
			rqb = append(rqb, '$')
		case NAMED:
			rqb = append(rqb, ':', 'a', 'r', 'g')
		case AT:
			rqb = append(rqb, '@', 'p')
		}
		rqb = strconv.AppendInt(rqb, int64(j), 10)
	}
	for i := 0; i < len(query); {
		if slow {
			if end, ok := skipSQLText(query, i); ok {
				rqb = append(rqb, query[i:end]...)
				i = end
				continue
			}
		}
		if query[i] != '?' {
			rqb = append(rqb, query[i])
			i++
			continue
		}
		if i+1 < len(query) && query[i+1] == '?' {
			rqb = append(rqb, '?')
			i += 2
			continue
		}
		if !isBindQuestionMark(query, i) {
			rqb = append(rqb, '?')
			i++
			continue
		}
		writeMarker()
		i++
	}
	return string(rqb)
}

// Previous rebind implementation, kept here for benchmarking purposes
// at least for now.
func oldRebind(bindType int, query string) string {
	switch bindType {
	case QUESTION, UNKNOWN:
		return query
	}
	rqb := make([]byte, 0, len(query)+10)
	var i, j int
	for i = strings.Index(query, "?"); i != -1; i = strings.Index(query, "?") {
		rqb = append(rqb, query[:i]...)
		switch bindType {
		case DOLLAR:
			rqb = append(rqb, '$')
		case NAMED:
			rqb = append(rqb, ':', 'a', 'r', 'g')
		case AT:
			rqb = append(rqb, '@', 'p')
		}
		j++
		rqb = strconv.AppendInt(rqb, int64(j), 10)
		query = query[i+1:]
	}
	return string(append(rqb, query...))
}

// Experimental implementation of Rebind which uses a bytes.Buffer. Kept for
// benchmarking purposes.
func rebindBuff(bindType int, query string) string {
	if bindType != DOLLAR {
		return query
	}
	b := make([]byte, 0, len(query))
	rqb := bytes.NewBuffer(b)
	j := 1
	for _, r := range query {
		if r == '?' {
			rqb.WriteRune('$')
			rqb.WriteString(strconv.Itoa(j))
			j++
		} else {
			rqb.WriteRune(r)
		}
	}
	return rqb.String()
}

func asSliceForIn(i any) (v reflect.Value, ok bool) {
	if i == nil {
		return reflect.Value{}, false
	}
	v = reflect.ValueOf(i)
	t := reflectx.Deref(v.Type())
	if t.Kind() != reflect.Slice {
		return reflect.Value{}, false
	}
	// []byte is a driver.Value type so it should not be expanded
	if t == reflect.TypeOf([]byte{}) {
		return reflect.Value{}, false
	}
	return v, true
}

// In expands slice values in args, returning the modified query string
// and a new arg list that can be executed by a database. The `query` should
// use the `?` bindVar.  The return value uses the `?` bindVar.
//
// '?' inside literals/comments and PostgreSQL JSON operators (?|, ?&, @?,
// data ? 'key') are not bind markers and consume no argument.
func In(query string, args ...any) (string, []any, error) {
	type argMeta struct {
		v      reflect.Value
		i      any
		length int
	}

	var flatArgsCount int
	var anySlices bool

	var stackMeta [32]argMeta
	var meta []argMeta
	if len(args) <= len(stackMeta) {
		meta = stackMeta[:len(args)]
	} else {
		meta = make([]argMeta, len(args))
	}

	for i, arg := range args {
		if a, ok := arg.(driver.Valuer); ok {
			var err error
			arg, err = a.Value()
			if err != nil {
				return "", nil, err
			}
		}
		if v, ok := asSliceForIn(arg); ok {
			meta[i].length = v.Len()
			meta[i].v = v
			anySlices = true
			flatArgsCount += meta[i].length
			if meta[i].length == 0 {
				return "", nil, errors.New("empty slice passed to 'in' query")
			}
		} else {
			meta[i].i = arg
			flatArgsCount++
		}
	}

	if !anySlices {
		return query, args, nil
	}

	newArgs := make([]any, 0, flatArgsCount)
	markers := questionMarkOffsets(query)
	if len(markers) > len(meta) {
		return "", nil, errors.New("number of bindVars exceeds arguments")
	}
	if len(markers) < len(meta) {
		return "", nil, errors.New("number of bindVars less than number arguments")
	}

	var buf strings.Builder
	buf.Grow(len(query) + len(", ?")*flatArgsCount)
	last := 0
	for arg, marker := range markers {
		buf.WriteString(query[last:marker])
		argMeta := meta[arg]
		if argMeta.length == 0 {
			buf.WriteByte('?')
			newArgs = append(newArgs, argMeta.i)
		} else {
			buf.WriteByte('?')
			for i := 1; i < argMeta.length; i++ {
				buf.WriteString(", ?")
			}
			newArgs = appendReflectSlice(newArgs, argMeta.v, argMeta.length)
		}
		last = marker + 1
	}
	buf.WriteString(query[last:])
	return buf.String(), newArgs, nil
}

func appendReflectSlice(args []any, v reflect.Value, vlen int) []any {
	switch val := v.Interface().(type) {
	case []any:
		args = append(args, val...)
	case []int:
		for i := range val {
			args = append(args, val[i])
		}
	case []string:
		for i := range val {
			args = append(args, val[i])
		}
	default:
		for si := 0; si < vlen; si++ {
			args = append(args, v.Index(si).Interface())
		}
	}
	return args
}
