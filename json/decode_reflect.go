package json

import (
	"encoding"
	"encoding/base64"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"unsafe"
)

// This file is the reflection-based decoder. It follows encoding/json's
// semantics: values are decoded into whatever they point at (allocating or
// reusing pointers), type mismatches are recorded and decoding continues,
// and Unmarshaler / TextUnmarshaler implementations are found through
// pointers and interfaces.

// saveError records the first non-fatal error; decoding continues.
func (d *decoder) saveError(err error) {
	if d.saved == nil {
		d.saved = d.addContext(err)
	}
}

func (d *decoder) addContext(err error) error {
	if e, ok := err.(*UnmarshalTypeError); ok && len(d.fieldStack) > 0 {
		names := make([]string, len(d.fieldStack))
		for i, c := range d.fieldStack {
			names[i] = c.f.name
		}
		e.Struct = d.fieldStack[len(d.fieldStack)-1].cs.typ.Name()
		e.Field = strings.Join(names, ".")
	}
	return err
}

func (d *decoder) typeError(value string, t reflect.Type) {
	d.saveError(&UnmarshalTypeError{Value: value, Type: t, Offset: int64(d.pos)})
}

// childErr is called when decoding the child value that began at start
// returned err. Type errors are recorded and the value skipped so decoding
// of its siblings continues; anything else aborts.
func (d *decoder) childErr(start int, err error) error {
	if e, ok := err.(*UnmarshalTypeError); ok {
		d.saveError(e)
		d.pos = start
		return d.skipValue()
	}
	return err
}

// indirect walks down v allocating pointers as needed until it reaches a
// non-pointer or finds an Unmarshaler / TextUnmarshaler.
func indirect(v reflect.Value, decodingNull bool) (Unmarshaler, encoding.TextUnmarshaler, reflect.Value) {
	v0 := v
	haveAddr := false
	if v.Kind() != reflect.Pointer && v.Type().Name() != "" && v.CanAddr() {
		haveAddr = true
		v = v.Addr()
	}
	for {
		if v.Kind() == reflect.Interface && !v.IsNil() {
			e := v.Elem()
			if e.Kind() == reflect.Pointer && !e.IsNil() && (!decodingNull || e.Elem().Kind() == reflect.Pointer) {
				haveAddr = false
				v = e
				continue
			}
		}
		if v.Kind() != reflect.Pointer {
			break
		}
		if decodingNull && v.CanSet() {
			break
		}
		if v.Elem().Kind() == reflect.Interface && v.Elem().Elem().Equal(v) {
			v = v.Elem()
			break
		}
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		if v.Type().NumMethod() > 0 && v.CanInterface() {
			if u, ok := v.Interface().(Unmarshaler); ok {
				return u, nil, reflect.Value{}
			}
			if !decodingNull {
				if u, ok := v.Interface().(encoding.TextUnmarshaler); ok {
					return nil, u, reflect.Value{}
				}
			}
		}
		if haveAddr {
			v = v0
			haveAddr = false
		} else {
			v = v.Elem()
		}
	}
	return nil, nil, v
}

// value decodes the JSON value at d.pos into v. An invalid v skips the value.
func (d *decoder) value(v reflect.Value) error {
	d.skipWS()
	if d.pos >= len(d.data) {
		return d.err("unexpected end of JSON input")
	}
	if !v.IsValid() {
		return d.skipValue()
	}
	switch d.data[d.pos] {
	case '{':
		return d.object(v)
	case '[':
		return d.array(v)
	default:
		return d.literalValue(v)
	}
}

func (d *decoder) literalValue(v reflect.Value) error {
	start := d.pos
	end, err := scanValue(d.data, start)
	if err != nil {
		return err
	}
	d.pos = end
	return d.literalStore(d.data[start:end], v, false)
}

func invalidQuoted(item []byte, t reflect.Type) error {
	return fmt.Errorf("json: invalid use of ,string struct tag, trying to unmarshal %q into %v", item, t)
}

// validQuotedItem reports whether item (from a `,string` field) is exactly one JSON string literal.
func validQuotedItem(item []byte) bool {
	end, ok := validateString(item, 0)
	return ok && end == len(item)
}

func unquoteItem(item []byte) string {
	inner := item[1 : len(item)-1]
	for i, c := range inner {
		if c == '\\' {
			s, _, err := decodeEscapedString(item, 1, 1+i)
			if err != nil {
				return coerceUTF8(string(inner))
			}
			return coerceUTF8(s)
		}
	}
	return coerceUTF8(string(inner))
}

func (d *decoder) literalStore(item []byte, v reflect.Value, fromQuoted bool) error {
	if len(item) == 0 {
		d.saveError(invalidQuoted(item, v.Type()))
		return nil
	}
	isNull := item[0] == 'n'
	u, ut, pv := indirect(v, isNull)
	if u != nil {
		return u.UnmarshalJSON(item)
	}
	if ut != nil {
		if item[0] != '"' {
			if fromQuoted {
				d.saveError(invalidQuoted(item, v.Type()))
				return nil
			}
			val := "number"
			switch item[0] {
			case 'n':
				val = "null"
			case 't', 'f':
				val = "bool"
			}
			d.typeError(val, v.Type())
			return nil
		}
		if fromQuoted && !validQuotedItem(item) {
			return invalidQuoted(item, v.Type())
		}
		return ut.UnmarshalText([]byte(unquoteItem(item)))
	}
	v = pv

	switch c := item[0]; c {
	case 'n':
		if fromQuoted && string(item) != "null" {
			d.saveError(invalidQuoted(item, v.Type()))
			return nil
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer, reflect.Map, reflect.Slice:
			v.SetZero()
		}
	case 't', 'f':
		value := item[0] == 't'
		if fromQuoted && string(item) != "true" && string(item) != "false" {
			d.saveError(invalidQuoted(item, v.Type()))
			break
		}
		switch v.Kind() {
		default:
			if fromQuoted {
				d.saveError(invalidQuoted(item, v.Type()))
			} else {
				d.typeError("bool", v.Type())
			}
		case reflect.Bool:
			v.SetBool(value)
		case reflect.Interface:
			if v.NumMethod() == 0 {
				v.Set(reflect.ValueOf(value))
			} else {
				d.typeError("bool", v.Type())
			}
		}
	case '"':
		if fromQuoted && !validQuotedItem(item) {
			return invalidQuoted(item, v.Type())
		}
		s := unquoteItem(item)
		switch v.Kind() {
		default:
			d.typeError("string", v.Type())
		case reflect.Slice:
			if v.Type().Elem().Kind() != reflect.Uint8 {
				d.typeError("string", v.Type())
				break
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				d.saveError(err)
				break
			}
			v.SetBytes(b)
		case reflect.String:
			if isNumberType(v.Type()) && !isValidNumber(s) {
				return fmt.Errorf("json: invalid number literal, trying to unmarshal %q into Number", item)
			}
			v.SetString(s)
		case reflect.Interface:
			if v.NumMethod() == 0 {
				v.Set(reflect.ValueOf(s))
			} else {
				d.typeError("string", v.Type())
			}
		}
	default: // number
		if c != '-' && (c < '0' || c > '9') {
			if fromQuoted {
				return invalidQuoted(item, v.Type())
			}
			return d.err("invalid character in literal")
		}
		s := string(item)
		switch v.Kind() {
		default:
			if v.Kind() == reflect.String && isNumberType(v.Type()) {
				if s == "" { // unreachable: item is non-empty
					break
				}
				v.SetString(s)
				break
			}
			if fromQuoted {
				return invalidQuoted(item, v.Type())
			}
			d.typeError("number", v.Type())
		case reflect.Interface:
			if v.NumMethod() != 0 {
				d.typeError("number", v.Type())
				break
			}
			n, err := d.convertNumber(s)
			if err != nil {
				d.saveError(err)
				break
			}
			v.Set(reflect.ValueOf(n))
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil || v.OverflowInt(n) {
				d.typeError("number "+s, v.Type())
				break
			}
			v.SetInt(n)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			n, err := strconv.ParseUint(s, 10, 64)
			if err != nil || v.OverflowUint(n) {
				d.typeError("number "+s, v.Type())
				break
			}
			v.SetUint(n)
		case reflect.Float32, reflect.Float64:
			n, err := strconv.ParseFloat(s, v.Type().Bits())
			if err != nil || v.OverflowFloat(n) {
				d.typeError("number "+s, v.Type())
				break
			}
			v.SetFloat(n)
		}
	}
	return nil
}

func (d *decoder) convertNumber(s string) (any, error) {
	if d.useNumber {
		return Number(s), nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil, &UnmarshalTypeError{Value: "number " + s, Type: reflect.TypeFor[float64](), Offset: int64(d.pos)}
	}
	return f, nil
}

// isNumberType reports whether t is this package's Number or encoding/json's.
func isNumberType(t reflect.Type) bool {
	return t == numberType || (t.Kind() == reflect.String && t.Name() == "Number" && t.PkgPath() == "encoding/json")
}

func isValidNumber(s string) bool {
	return s != "" && scanJSONNumberString(s, 0) == len(s)
}

func (d *decoder) array(v reflect.Value) error {
	if err := d.enter(); err != nil {
		return err
	}
	err := d.arrayInner(v)
	d.depth--
	return err
}

func (d *decoder) arrayInner(v reflect.Value) error {
	u, ut, pv := indirect(v, false)
	if u != nil {
		start := d.pos
		if err := d.skipValue(); err != nil {
			return err
		}
		return u.UnmarshalJSON(d.data[start:d.pos])
	}
	if ut != nil {
		d.typeError("array", v.Type())
		return d.skipValue()
	}
	v = pv
	switch v.Kind() {
	case reflect.Interface:
		if v.NumMethod() == 0 {
			val, err := d.parseAny()
			if err != nil {
				return err
			}
			v.Set(reflect.ValueOf(val))
			return nil
		}
		fallthrough
	default:
		d.typeError("array", v.Type())
		return d.skipValue()
	case reflect.Array, reflect.Slice:
	}

	d.pos++ // [
	i := 0
	for {
		d.skipWS()
		if d.data[d.pos] == ']' {
			d.pos++
			break
		}
		if i > 0 {
			d.pos++ // ','
			d.skipWS()
		}
		if v.Kind() == reflect.Slice {
			if i >= v.Cap() {
				v.Grow(1)
			}
			if i >= v.Len() {
				v.SetLen(i + 1)
			}
		}
		var elem reflect.Value
		if i < v.Len() {
			elem = v.Index(i)
		}
		start := d.pos
		if err := d.value(elem); err != nil {
			if err = d.childErr(start, err); err != nil {
				return err
			}
		}
		i++
	}
	if i < v.Len() {
		if v.Kind() == reflect.Array {
			for ; i < v.Len(); i++ {
				v.Index(i).SetZero()
			}
		} else {
			v.SetLen(i)
		}
	}
	if i == 0 && v.Kind() == reflect.Slice {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}
	return nil
}

func (d *decoder) object(v reflect.Value) error {
	if err := d.enter(); err != nil {
		return err
	}
	err := d.objectInner(v)
	d.depth--
	return err
}

func validMapKeyType(kt reflect.Type) bool {
	if reflect.PointerTo(kt).Implements(textUnmarshalerType) {
		return true
	}
	switch kt.Kind() {
	case reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return true
	}
	return false
}

func (d *decoder) objectInner(v reflect.Value) error {
	u, ut, pv := indirect(v, false)
	if u != nil {
		start := d.pos
		if err := d.skipValue(); err != nil {
			return err
		}
		return u.UnmarshalJSON(d.data[start:d.pos])
	}
	if ut != nil {
		d.typeError("object", v.Type())
		return d.skipValue()
	}
	v = pv
	t := v.Type()

	if v.Kind() == reflect.Interface && v.NumMethod() == 0 {
		val, err := d.parseAny()
		if err != nil {
			return err
		}
		v.Set(reflect.ValueOf(val))
		return nil
	}
	switch v.Kind() {
	case reflect.Struct:
		if v.CanAddr() {
			return d.decodeCompiledStructInner(getCompiledDecStruct(t), v.Addr().UnsafePointer())
		}
		tmp := reflect.New(t)
		tmp.Elem().Set(v)
		return d.decodeCompiledStructInner(getCompiledDecStruct(t), tmp.UnsafePointer())
	case reflect.Map:
		if !validMapKeyType(t.Key()) {
			d.typeError("object", t)
			return d.skipValue()
		}
		if v.IsNil() {
			v.Set(reflect.MakeMap(t))
		}
	default:
		d.typeError("object", t)
		return d.skipValue()
	}

	d.pos++ // {
	var mapElem reflect.Value
	for {
		d.skipWS()
		if d.data[d.pos] == '}' {
			d.pos++
			return nil
		}
		if d.data[d.pos] == ',' {
			d.pos++
			d.skipWS()
		}
		keyStart := d.pos
		key, err := d.string()
		if err != nil {
			return err
		}
		d.skipWS()
		d.pos++ // ':'
		d.skipWS()

		if !mapElem.IsValid() {
			mapElem = reflect.New(t.Elem()).Elem()
		} else {
			mapElem.SetZero()
		}
		start := d.pos
		if err := d.value(mapElem); err != nil {
			if err = d.childErr(start, err); err != nil {
				return err
			}
		}

		kt := t.Key()
		var kv reflect.Value
		if reflect.PointerTo(kt).Implements(textUnmarshalerType) {
			kv = reflect.New(kt)
			if err := kv.Interface().(encoding.TextUnmarshaler).UnmarshalText([]byte(key)); err != nil {
				return err
			}
			kv = kv.Elem()
		} else {
			switch kt.Kind() {
			case reflect.String:
				kv = reflect.New(kt).Elem()
				kv.SetString(key)
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
				n, err := strconv.ParseInt(key, 10, 64)
				if err != nil || reflect.Zero(kt).OverflowInt(n) {
					d.saveError(&UnmarshalTypeError{Value: "number " + key, Type: kt, Offset: int64(keyStart + 1)})
					break
				}
				kv = reflect.New(kt).Elem()
				kv.SetInt(n)
			case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
				n, err := strconv.ParseUint(key, 10, 64)
				if err != nil || reflect.Zero(kt).OverflowUint(n) {
					d.saveError(&UnmarshalTypeError{Value: "number " + key, Type: kt, Offset: int64(keyStart + 1)})
					break
				}
				kv = reflect.New(kt).Elem()
				kv.SetUint(n)
			}
		}
		if kv.IsValid() {
			v.SetMapIndex(kv, mapElem)
		}
	}
}

// decodeField decodes the value at d.pos into the struct field at fp,
// honouring the `,string` option.
func (d *decoder) decodeField(f *decField, fp unsafe.Pointer) error {
	if !f.asString {
		return f.dec(d, fp)
	}
	d.skipWS()
	switch d.data[d.pos] {
	case 'n':
		return f.dec(d, fp)
	case '"':
		s, err := d.string()
		if err != nil {
			return err
		}
		return d.literalStore([]byte(s), reflect.NewAt(f.typ, fp).Elem(), true)
	default:
		if err := d.skipValue(); err != nil {
			return err
		}
		d.saveError(fmt.Errorf("json: invalid use of ,string struct tag, trying to unmarshal unquoted value into %v", f.typ))
		return nil
	}
}
