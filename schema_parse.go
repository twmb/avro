package avro

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
)

// parseSchemaTree decodes a schema's JSON text into the parse tree. We decode
// once into a generic tree and walk that, since a json.Unmarshaler on aschema
// and afield would scan each subtree again per level.
func parseSchemaTree(schema string) (*aschema, error) {
	// decodeSchemaAny leaves each number as its literal, which a default needs.
	v, err := decodeSchemaAny(schema)
	if err != nil {
		return nil, boundJSONErrorEcho(err)
	}
	var s aschema
	if err := aschemaFromAny(v, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// aschemaFromAny builds the parse tree of v. It returns the first error, and s
// has whatever has the right shape.
func aschemaFromAny(v any, s *aschema) (err error) {
	switch t := v.(type) {
	case string:
		s.primitive = t
	case []any:
		s.union = make([]aschema, len(t))
		for i := range t {
			err = cmp.Or(err, aschemaFromAny(t[i], &s.union[i]))
		}
	case map[string]any:
		s.object, err = aobjectFromMap(t)
	default:
		err = errors.New("invalid schema")
	}
	return err
}

// schemaTypeMismatch is the error of a key with the wrong JSON type.
func schemaTypeMismatch(key, want string) error {
	return fmt.Errorf("invalid schema: %q must be a JSON %s", key, want)
}

func aobjectFromMap(m map[string]any) (o *aobject, err error) {
	o = &aobject{m: m}
	if v, ok := m["type"]; ok {
		o.Type, err = stringFrom("type", v)
	}
	var hasDoc bool
	o.doc, hasDoc = m["doc"].(string)
	o.present.setIf(hasDoc, presDoc)
	// We check a structural or naming key's shape only where the kind binds it.
	// Elsewhere a malformed body stays a property, as in Java and fastavro, and
	// a well-formed one goes on the field, which o.present records.
	for _, k := range [...]string{"name", "namespace", "symbols", "aliases", "items", "values", "size", "fields"} {
		if v, ok := m[k]; ok {
			bit, _ := strayKeyBit(k)
			if e := o.read(k, v); e == nil {
				o.present |= bit
			} else if strayKeyBinds(o.Type, k) {
				err = cmp.Or(err, e)
			}
		}
	}
	// A non-string logicalType can never name a logical type, so it is only a
	// prop, as in Java, fastavro, and goavro.
	o.Logical = propString(m["logicalType"])
	// Only a decimal needs these two to be numbers. afieldFromAny checks them
	// where the decimal is on the field.
	o.Scale, o.scaleErr = intPtrFrom(m, "scale")
	o.Precision, o.precisionErr = intPtrFrom(m, "precision")
	if decimalConsumesPrecisionScale(o.Type, o.Logical) {
		err = cmp.Or(err, o.scaleErr, o.precisionErr)
	}
	for k, v := range m {
		_, prop := v.(refProp)
		switch k {
		case "logicalType", "precision", "scale":
			prop = true
		case "default":
			_, ok := v.(string)
			prop = prop || !ok
		case "aliases", "namespace":
			// A value of the wrong type stays in [SchemaNode.Props], so that
			// Schema writes it back for a parse to reject.
			bit, _ := strayKeyBit(k)
			prop = prop || !o.present.has(bit)
		}
		if !prop && schemaReservedKeyForObject(k, v, o.Type, "", o.present) {
			continue
		}
		if o.extra == nil {
			o.extra = make(map[string]any)
		}
		o.extra[k] = v
	}
	return o, cmp.Or(err, defaultErr(m))
}

// read sets o's field for the key k from v. If v has the wrong shape, it
// returns an error, and sets what it can only if o's type binds k.
func (o *aobject) read(k string, v any) (err error) {
	switch k {
	case "name":
		o.Name, err = stringFrom(k, v)
	case "namespace":
		var ns string
		if ns, err = stringFrom(k, v); err == nil {
			o.Namespace = &ns
		}
	case "symbols":
		o.Symbols, err = stringSliceFrom(k, v)
	case "aliases":
		o.Aliases, err = stringSliceFrom(k, v)
	case "items", "values":
		s := new(aschema)
		if err = aschemaFromAny(v, s); err != nil && !strayKeyBinds(o.Type, k) {
			return err
		}
		if k == "items" {
			o.Items = s
		} else {
			o.Values = s
		}
	case "size":
		var l laxInt
		if l, err = decodeLaxInt(k, v); err == nil {
			o.Size = &l
		}
	case "fields":
		arr, ok := v.([]any)
		if !ok {
			return schemaTypeMismatch(k, "array")
		}
		fields := make([]afield, len(arr))
		for i := range arr {
			err = cmp.Or(err, afieldFromAny(arr[i], &fields[i]))
		}
		if err == nil || strayKeyBinds(o.Type, k) {
			o.Fields = fields
		}
	}
	return err
}

// defaultErr returns the error of a "default" in m that json cannot write,
// which a Props value of a [SchemaNode] can have.
func defaultErr(m map[string]any) error {
	switch v := m["default"].(type) {
	case nil, bool, string:
		return nil
	default:
		_, err := json.Marshal(v)
		return err
	}
}

func afieldFromAny(v any, f *afield) (err error) {
	m, ok := v.(map[string]any)
	if !ok {
		return errors.New("invalid record field: must be a JSON object")
	}
	f.m = m
	name, named := m["name"]
	if named {
		f.Name, err = stringFrom("name", name)
	}
	typ, typed := m["type"]
	// We need these two only once we know the type.
	var scaleErr, precisionErr error
	if !named || !typed || len(m) > 2 { // most fields have only the two
		if v, ok := m["order"]; ok {
			s, e := stringFrom("order", v)
			f.Order, err = s, cmp.Or(err, e)
		}
		if v, ok := m["aliases"]; ok {
			s, e := stringSliceFrom("aliases", v)
			f.Aliases, err = s, cmp.Or(err, e)
		}
		f.Logical = propString(m["logicalType"])
		f.Scale, scaleErr = intPtrFrom(m, "scale")
		f.Precision, precisionErr = intPtrFrom(m, "precision")
		err = cmp.Or(err, defaultErr(m))
	}
	if typed {
		f.Type = &aschema{}
		err = cmp.Or(err, aschemaFromAny(typ, f.Type))
	}

	// A flat field's type has its keys on the field.
	if f.Type != nil && f.Type.primitive != "" && flatFieldNeedsLift(m, f.Type.primitive) {
		o, e := aobjectFromMap(flatLiftTypeMap(m, f.Type.primitive))
		f.Type, f.flat = &aschema{object: o}, true
		f.Logical, f.Scale, f.Precision = "", nil, nil
		return cmp.Or(err, e)
	}
	// A malformed scale beside a decimal is an error, since the decimal would
	// otherwise have a scale of 0, which changes every value. Anywhere else, a
	// malformed scale is a property, as in Java and fastavro.
	o := f.liftFieldLogicalIntoType()
	if err != nil || o == nil || !decimalConsumesPrecisionScale(o.Type, o.Logical) {
		return err
	}
	if precisionErr != nil {
		return fmt.Errorf("invalid record field %q: %w", "precision", precisionErr)
	}
	if scaleErr != nil {
		return fmt.Errorf("invalid record field %q: %w", "scale", scaleErr)
	}
	// The decimal reads the type's own precision or scale where the field has
	// none, so a malformed one there is an error. So is one beside a field's
	// scale of 0, which Root reports as no scale.
	if f.Precision == nil && o.precisionErr != nil {
		return fmt.Errorf("invalid schema %q: %w", "precision", o.precisionErr)
	}
	if (f.Scale == nil || *f.Scale == 0) && o.scaleErr != nil {
		return fmt.Errorf("invalid schema %q: %w", "scale", o.scaleErr)
	}
	return nil
}

// flatFieldNeedsLift reports whether m is a field in goavro's flat format: its
// type is the name of a complex kind, tp, and that kind's key is on the field.
func flatFieldNeedsLift(m map[string]any, tp string) bool {
	for _, key := range [...]string{"symbols", "items", "values", "fields", "size"} {
		if _, ok := m[key]; ok && strayKeyBinds(tp, key) {
			return true
		}
	}
	return false
}

// flatLiftTypeMap returns the type of a flat field: its keys but for the
// field's own, and a name only for a named kind.
func flatLiftTypeMap(m map[string]any, tp string) map[string]any {
	named := isNamedKind(tp)
	typeMap := make(map[string]any, len(m))
	for k, v := range m {
		switch k {
		case "default", "order":
		case "aliases":
			// Flat-format aliases belong to the field, not the type.
		case "name", "namespace":
			if named {
				typeMap[k] = v
			}
		default:
			typeMap[k] = v
		}
	}
	return typeMap
}

// stringFrom returns v, the value of key, which must be a string.
func stringFrom(key string, v any) (string, error) {
	s, ok := v.(string)
	if !ok {
		return "", schemaTypeMismatch(key, "string")
	}
	return s, nil
}

// stringSliceFrom returns v, the value of key, as a []string.
func stringSliceFrom(key string, v any) ([]string, error) {
	arr, ok := v.([]any)
	if !ok {
		return nil, schemaTypeMismatch(key, "array")
	}
	out := make([]string, len(arr))
	for i := range arr {
		if out[i], ok = arr[i].(string); !ok {
			return nil, schemaTypeMismatch(key, "array of strings")
		}
	}
	return out, nil
}

// jsonNullBody reports whether raw is null, which a typed decode takes as a
// zero. We ask the JSON, since a value in Props can be a nil pointer or a
// json.RawMessage.
func jsonNullBody(raw []byte) bool {
	return string(raw) == "null"
}

// decodeLaxInt reads a "size": an integer, or one in quotes, as the spec's
// [INTEGERS] has it.
func decodeLaxInt(key string, v any) (laxInt, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return 0, err
	}
	if jsonNullBody(raw) {
		return 0, schemaTypeMismatch(key, "integer")
	}
	var l laxInt
	if err := l.UnmarshalJSON(raw); err != nil {
		return 0, err
	}
	return l, nil
}

// intPtrFrom returns m[key] as an int, or nil if it is absent. A null is an
// error, since a decimal needs a number.
func intPtrFrom(m map[string]any, key string) (*int, error) {
	v, ok := m[key]
	if !ok {
		return nil, nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if jsonNullBody(raw) {
		return nil, schemaTypeMismatch(key, "integer")
	}
	var n int
	if err := json.Unmarshal(raw, &n); err != nil {
		return nil, boundJSONErrorEcho(err)
	}
	return &n, nil
}

// strayKeyBinds reports whether a type of kind typ binds key. On any other
// kind, a malformed value of key is no error. [schemaKeyBinds] also answers for
// a key that depends on the value or the logical type.
func strayKeyBinds(typ, key string) bool {
	switch key {
	case "type", "doc":
		return true
	case "items":
		return typ == "array"
	case "values":
		return typ == "map"
	case "fields":
		return isRecordKind(typ)
	case "symbols":
		return typ == "enum"
	case "size":
		return typ == "fixed"
	case "name", "namespace", "aliases":
		return isNamedKind(typ)
	case "default":
		// A field's default is not read here.
		return typ == "enum"
	case "order":
		// Only a field has it, as in Java.
		return false
	}
	return false
}

// strayPresence returns the presence bit of a key on a reference, if v has the
// right shape for it, else 0.
func strayPresence(k string, v any) presenceSet {
	bit, stray := strayKeyBit(k)
	if !stray || new(aobject).read(k, v) != nil {
		return 0
	}
	return bit
}
