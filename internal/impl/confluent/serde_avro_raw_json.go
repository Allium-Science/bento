package confluent

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/linkedin/goavro/v2"
)

// This file converts the plain JSON documents accepted by avro_raw_json into
// goavro native values in a single schema-directed pass over the text. It
// produces the value that the codec from goavro.NewCodecForStandardJSONFull
// returns from NativeFromTextual, which then goes to BinaryFromNative.
//
// goavro decodes every union value generically with encoding/json to learn its
// JSON type, throws the result away and parses the same bytes again with the
// member codecs, and it does so again for each union nested inside. Here the
// union member is chosen from the first byte of the value and the value is read
// once.
//
// The reader mirrors goavro's StandardJSONFull text rules, including their
// quirks, so the two must not drift apart. The differential tests in
// serde_avro_raw_json_test.go compare both over a wide set of schemas and
// documents and are the guard against that.
//
// The file has three parts: the schema model and the decision whether a schema
// is supported, the handling of field defaults, and the JSON reader.

// avroRawJSONReader reads documents for one schema. It is immutable after
// construction and safe for concurrent use.
type avroRawJSONReader struct {
	root *avroType
}

// These codecs decode strings and bytes that contain escape sequences, so that
// escape handling is goavro's own. Their text decoders keep no state, so they
// are shared by all readers and goroutines.
var (
	avroStringCodec = mustNewAvroCodec(`"string"`)
	avroBytesCodec  = mustNewAvroCodec(`"bytes"`)
)

func mustNewAvroCodec(schema string) *goavro.Codec {
	codec, err := goavro.NewCodec(schema)
	if err != nil {
		panic(err)
	}
	return codec
}

type avroKind uint8

const (
	avroNull avroKind = iota
	avroBoolean
	avroInt
	avroLong
	avroFloat
	avroDouble
	avroString
	avroBytes
	avroRecord
	avroArray
	avroMap
	avroUnion
	avroTimestampMillis
	avroTimestampMicros
	avroTimeMillis
	avroTimeMicros
	avroDate
)

var avroPrimitiveKinds = map[string]avroKind{
	"null":    avroNull,
	"boolean": avroBoolean,
	"int":     avroInt,
	"long":    avroLong,
	"float":   avroFloat,
	"double":  avroDouble,
	"bytes":   avroBytes,
	"string":  avroString,
}

// avroLogicalKinds is keyed by "<type>.<logicalType>", like goavro's own
// codec table.
var avroLogicalKinds = map[string]avroKind{
	"long.timestamp-millis": avroTimestampMillis,
	"long.timestamp-micros": avroTimestampMicros,
	"int.time-millis":       avroTimeMillis,
	"long.time-micros":      avroTimeMicros,
	"int.date":              avroDate,
}

// avroTypeNames are names a record must not have as its short name. Eight of
// them (boolean, bytes, double, float, int, long, string and union) select how
// goavro converts the default of a field whose type has that short name. The
// others would shadow a built-in type in goavro's table of named types.
var avroTypeNames = map[string]struct{}{
	"null": {}, "boolean": {}, "int": {}, "long": {}, "float": {}, "double": {},
	"bytes": {}, "string": {}, "array": {}, "map": {}, "record": {}, "enum": {}, "fixed": {}, "union": {},
}

type avroType struct {
	kind avroKind

	// name is the key goavro uses to wrap a value of this type in a union.
	name string

	fields     []avroField    // records
	fieldIndex map[string]int // records: field name to index in fields
	elem       *avroType      // arrays and maps: the item or value type
	members    []avroMember   // unions: in schema order
	plan       avroUnionPlan  // unions
}

type avroField struct {
	name       string
	typ        *avroType
	def        any
	hasDefault bool
}

type avroMember struct {
	name string
	typ  *avroType
}

// avroUnionPlan holds, for each kind of JSON value, the one member that can
// accept it. Construction rejects unions in which two members could.
type avroUnionPlan struct {
	hasNull bool
	boolean *avroMember
	text    *avroMember // string or bytes
	array   *avroMember
	object  *avroMember // record or map

	// numbers is indexed by the number* constants.
	numbers [4]*avroMember

	// nullAsNaN is the member that takes JSON null when the union has no null
	// member: a float or double, which both read null as NaN.
	nullAsNaN *avroMember
}

// The order of goavro's numeric member names after sorting; a JSON number is
// offered to the members in this order.
const (
	numberDouble = iota
	numberFloat
	numberInt
	numberLong
)

// newAvroRawJSONReader returns a reader for the schema, or an error when the
// schema is not one the reader models exactly. The caller decides once per
// schema: with an error, goavro's NativeFromTextual must be used for every
// message. The schema must be one that goavro accepts, which is what rules out
// duplicate names and malformed defaults here.
//
// A schema is supported when its root is a record and every type in it is a
// null, boolean, int, long, float, double, string or bytes, a timestamp-millis,
// timestamp-micros, time-millis, time-micros or date logical type outside a
// union, an array, a map, a union, or a non-recursive record.
//
// These are declined:
//   - enum, fixed and every other logical type, a logical type inside a union,
//     and recursive records.
//   - A root that is not a record.
//   - Unions in which goavro's choice of member is ambiguous or depends on the
//     documents it has already read, because it reorders the member list shared
//     by all readers of the codec: string with bytes, record with map, two
//     records, and float with double when there is no null member.
func newAvroRawJSONReader(schema string) (*avroRawJSONReader, error) {
	var raw any
	if err := json.Unmarshal([]byte(schema), &raw); err != nil {
		return nil, err
	}
	b := &avroTypeBuilder{named: map[string]*avroType{}, building: map[*avroType]bool{}}
	root, err := b.build(raw, "")
	if err != nil {
		return nil, err
	}
	if root.kind != avroRecord {
		return nil, errors.New("root type is not a record")
	}
	return &avroRawJSONReader{root: root}, nil
}

// avroNativeFromRawJSON converts a JSON document to the goavro native value for
// codec. A message the reader cannot read goes to goavro, so the set of
// accepted documents and the error returned are exactly goavro's. A nil reader
// means the schema is not supported and goavro reads every message.
func avroNativeFromRawJSON(codec *goavro.Codec, reader *avroRawJSONReader, data []byte) (any, error) {
	if reader != nil {
		if datum, err := reader.read(data); err == nil {
			return datum, nil
		}
	}
	datum, _, err := codec.NativeFromTextual(data)
	return datum, err
}

// ---- Schema model -----------------------------------------------------------

type avroTypeBuilder struct {
	named    map[string]*avroType // records by full name
	building map[*avroType]bool   // records whose fields are being built
}

func avroUnsupported(format string, args ...any) error {
	return fmt.Errorf("unsupported avro schema: "+format, args...)
}

// build mirrors goavro's type resolution for the supported constructs.
// enclosing is the namespace of the enclosing record.
func (b *avroTypeBuilder) build(schema any, enclosing string) (*avroType, error) {
	switch s := schema.(type) {
	case string:
		return b.buildNamed(s, enclosing, nil)
	case []any:
		return b.buildUnion(s, enclosing)
	case map[string]any:
		switch t := s["type"].(type) {
		case string:
			return b.buildNamed(t, enclosing, s)
		case map[string]any, []any:
			return b.build(t, enclosing)
		}
		return nil, avroUnsupported("type object without a usable type")
	}
	return nil, avroUnsupported("unexpected schema value %T", schema)
}

// buildNamed builds the type called typeName: a primitive, a reference to a
// record defined earlier, or an array, map or record. sm is the schema object
// it came from, nil for a bare name.
func (b *avroTypeBuilder) buildNamed(typeName, enclosing string, sm map[string]any) (*avroType, error) {
	if logical := sm["logicalType"]; logical != nil {
		name := fmt.Sprintf("%s.%v", typeName, logical)
		kind, ok := avroLogicalKinds[name]
		if !ok {
			return nil, avroUnsupported("logical type %s", name)
		}
		return &avroType{kind: kind, name: name}, nil
	}
	if kind, ok := avroPrimitiveKinds[typeName]; ok {
		return &avroType{kind: kind, name: typeName}, nil
	}
	ref, ok := b.named[typeName]
	if !ok && enclosing != "" {
		ref, ok = b.named[enclosing+"."+typeName]
	}
	if ok {
		if b.building[ref] {
			return nil, avroUnsupported("recursive record %s", ref.name)
		}
		return ref, nil
	}
	switch typeName {
	case "array", "map":
		key, kind := "items", avroArray
		if typeName == "map" {
			key, kind = "values", avroMap
		}
		elemSchema, ok := sm[key]
		if !ok {
			return nil, avroUnsupported("%s without %s", typeName, key)
		}
		elem, err := b.build(elemSchema, enclosing)
		if err != nil {
			return nil, err
		}
		return &avroType{kind: kind, name: typeName, elem: elem}, nil
	case "record":
		return b.buildRecord(sm, enclosing)
	}
	return nil, avroUnsupported("type %q", typeName)
}

// avroFullName mirrors goavro's name resolution: a dotted name is already
// full, otherwise the namespace of the schema object wins over the enclosing
// one.
func avroFullName(name, namespace, enclosing string) (full, resolvedNamespace string) {
	if namespace, _, found := strings.CutLast(name, "."); found {
		return name, namespace
	}
	if namespace != "" {
		return namespace + "." + name, namespace
	}
	if enclosing != "" {
		return enclosing + "." + name, enclosing
	}
	return name, ""
}

func avroSchemaName(sm map[string]any, enclosing string) (full, namespace string, err error) {
	name, ok := sm["name"].(string)
	if !ok || name == "" {
		return "", "", avroUnsupported("schema without a name")
	}
	var declared string
	if v, ok := sm["namespace"]; ok {
		if declared, ok = v.(string); !ok {
			return "", "", avroUnsupported("namespace that is not a string")
		}
	}
	full, namespace = avroFullName(name, declared, enclosing)
	return full, namespace, nil
}

func avroShortName(full string) string {
	return full[strings.LastIndexByte(full, '.')+1:]
}

func (b *avroTypeBuilder) buildRecord(sm map[string]any, enclosing string) (*avroType, error) {
	full, namespace, err := avroSchemaName(sm, enclosing)
	if err != nil {
		return nil, err
	}
	if _, special := avroTypeNames[avroShortName(full)]; special {
		return nil, avroUnsupported("record named %q", full)
	}
	fieldSchemas, ok := sm["fields"].([]any)
	if !ok {
		return nil, avroUnsupported("record without fields")
	}

	rec := &avroType{kind: avroRecord, name: full, fieldIndex: make(map[string]int, len(fieldSchemas))}
	b.named[full] = rec
	b.building[rec] = true
	defer delete(b.building, rec)

	for _, fs := range fieldSchemas {
		fm, ok := fs.(map[string]any)
		if !ok {
			return nil, avroUnsupported("record field that is not an object")
		}
		typ, err := b.build(fm, namespace)
		if err != nil {
			return nil, err
		}
		fullName, _, err := avroSchemaName(fm, namespace)
		if err != nil {
			return nil, err
		}
		field := avroField{name: avroShortName(fullName), typ: typ}
		if def, ok := fm["default"]; ok {
			if field.def, err = avroFieldDefault(typ, def); err != nil {
				return nil, err
			}
			field.hasDefault = true
		}
		rec.fieldIndex[field.name] = len(rec.fields)
		rec.fields = append(rec.fields, field)
	}
	return rec, nil
}

func (b *avroTypeBuilder) buildUnion(schemas []any, enclosing string) (*avroType, error) {
	if len(schemas) == 0 {
		return nil, avroUnsupported("empty union")
	}
	u := &avroType{kind: avroUnion, name: "union", members: make([]avroMember, 0, len(schemas))}
	for _, s := range schemas {
		typ, err := b.build(s, enclosing)
		if err != nil {
			return nil, err
		}
		u.members = append(u.members, avroMember{name: typ.name, typ: typ})
	}

	plan := &u.plan
	for i := range u.members {
		m := &u.members[i]
		var slot **avroMember
		switch m.typ.kind {
		case avroNull:
			plan.hasNull = true
			continue
		case avroBoolean:
			slot = &plan.boolean
		case avroString, avroBytes:
			slot = &plan.text
		case avroArray:
			slot = &plan.array
		case avroRecord, avroMap:
			slot = &plan.object
		case avroDouble:
			slot = &plan.numbers[numberDouble]
		case avroFloat:
			slot = &plan.numbers[numberFloat]
		case avroInt:
			slot = &plan.numbers[numberInt]
		case avroLong:
			slot = &plan.numbers[numberLong]
		default:
			return nil, avroUnsupported("union member %s", m.name)
		}
		if *slot != nil {
			return nil, avroUnsupported("union members %s and %s accept the same JSON value", (*slot).name, m.name)
		}
		*slot = m
	}

	if !plan.hasNull {
		double, float := plan.numbers[numberDouble], plan.numbers[numberFloat]
		switch {
		case double != nil && float != nil:
			return nil, avroUnsupported("union with float and double but no null")
		case double != nil:
			plan.nullAsNaN = double
		case float != nil:
			plan.nullAsNaN = float
		}
	}
	return u, nil
}

// ---- Defaults ---------------------------------------------------------------

// avroFieldDefault converts a schema default to the value goavro substitutes
// for an absent field, so that BinaryFromNative receives the same value. A
// default that goavro would refuse is not supported; goavro fails to build such
// a codec anyway.
func avroFieldDefault(typ *avroType, def any) (any, error) {
	mismatch := func() (any, error) {
		return nil, avroUnsupported("default %v for %s", def, typ.name)
	}
	switch typ.kind {
	case avroBoolean:
		if v, ok := def.(bool); ok {
			return v, nil
		}
	case avroBytes:
		if v, ok := def.(string); ok {
			return []byte(v), nil
		}
	case avroString:
		if v, ok := def.(string); ok {
			return v, nil
		}
	case avroDouble:
		if v, ok := def.(float64); ok {
			return v, nil
		}
	case avroFloat:
		if v, ok := def.(float64); ok {
			return float32(v), nil
		}
	case avroInt:
		if v, ok := def.(float64); ok {
			return int32(v), nil
		}
	case avroLong:
		if v, ok := def.(float64); ok {
			return int64(v), nil
		}
	case avroUnion:
		// The default belongs to the first member, and the string "null"
		// stands for the null value.
		if def == "null" {
			def = nil
		}
		first := typ.members[0].name
		if def == nil && first == "null" {
			return nil, nil
		}
		return map[string]any{first: def}, nil
	default:
		// Null, records, arrays, maps and logical types keep the decoded schema
		// value.
		return def, nil
	}
	return mismatch()
}

// ---- Reader -----------------------------------------------------------------

// avroMaxDepth is encoding/json's nesting limit, which applies to every value
// below a union in goavro's decoding. It is applied everywhere here; a deeper
// document goes to goavro.
// The reader counts depth from the document root, which makes it one level
// stricter than encoding/json is on a union value. Being stricter only sends
// such a document to goavro.
const avroMaxDepth = 10000

// errAvroRawJSON means "let goavro read this document". It does not imply that
// goavro rejects the document.
var errAvroRawJSON = errors.New("document not read by the schema-directed reader")

// read returns the native value goavro's NativeFromTextual returns for data.
// Like callers of NativeFromTextual it ignores whatever follows the root value.
func (r *avroRawJSONReader) read(data []byte) (any, error) {
	c := avroJSONCursor{data: data, reader: r}
	return c.value(r.root, false)
}

// avroJSONCursor is the position in one document. The inUnion arguments say
// whether a value sits below a union, where goavro first decodes the whole
// value with encoding/json and so rejects every number beyond float64.
type avroJSONCursor struct {
	data   []byte
	pos    int
	depth  int
	reader *avroRawJSONReader
}

// skipSpace skips the whitespace encoding/json knows. goavro skips more kinds
// outside unions; a document using them goes to goavro.
func (c *avroJSONCursor) skipSpace() {
	for c.pos < len(c.data) {
		switch c.data[c.pos] {
		case ' ', '\t', '\n', '\r':
			c.pos++
		default:
			return
		}
	}
}

func (c *avroJSONCursor) consume(b byte) error {
	c.skipSpace()
	if c.pos >= len(c.data) || c.data[c.pos] != b {
		return errAvroRawJSON
	}
	c.pos++
	return nil
}

func (c *avroJSONCursor) literal(lit string) bool {
	if end := c.pos + len(lit); end <= len(c.data) && string(c.data[c.pos:end]) == lit {
		c.pos = end
		return true
	}
	return false
}

// next reads the byte after a value inside an array or object: true when it is
// the closing byte, false when it is a comma.
func (c *avroJSONCursor) next(closing byte) (bool, error) {
	c.skipSpace()
	if c.pos >= len(c.data) {
		return false, errAvroRawJSON
	}
	b := c.data[c.pos]
	c.pos++
	switch b {
	case closing:
		return true, nil
	case ',':
		return false, nil
	}
	return false, errAvroRawJSON
}

// open consumes the opening byte of an array or object and enters it.
func (c *avroJSONCursor) open(b byte) error {
	if c.data[c.pos] != b {
		return errAvroRawJSON
	}
	c.pos++
	if c.depth++; c.depth > avroMaxDepth {
		return errAvroRawJSON
	}
	return nil
}

// closeIfEmpty consumes the closing byte when the container has no elements.
func (c *avroJSONCursor) closeIfEmpty(closing byte) bool {
	c.skipSpace()
	if c.pos < len(c.data) && c.data[c.pos] == closing {
		c.pos++
		return true
	}
	return false
}

// value reads a value of type typ. The cursor is on the value's first byte
// after any whitespace.
func (c *avroJSONCursor) value(typ *avroType, inUnion bool) (any, error) {
	c.skipSpace()
	if c.pos >= len(c.data) {
		return nil, errAvroRawJSON
	}
	switch typ.kind {
	case avroUnion:
		return c.union(&typ.plan)
	case avroRecord:
		return c.record(typ, inUnion)
	case avroArray:
		return c.array(typ, inUnion)
	case avroMap:
		return c.mapValue(typ, inUnion)
	case avroString:
		return c.text(false)
	case avroBytes:
		return c.text(true)
	case avroBoolean:
		return c.boolean()
	case avroNull:
		if c.literal("null") {
			return nil, nil
		}
		return nil, errAvroRawJSON
	case avroFloat, avroDouble:
		return c.floating(typ.kind == avroFloat, inUnion)
	}
	return c.integer(typ.kind)
}

func (c *avroJSONCursor) boolean() (any, error) {
	if c.literal("true") {
		return true, nil
	}
	if c.literal("false") {
		return false, nil
	}
	return nil, errAvroRawJSON
}

// scanString advances over a JSON string using encoding/json's grammar and
// reports whether it contains escape sequences. raw excludes the quotes.
func (c *avroJSONCursor) scanString() (raw []byte, escaped bool, err error) {
	d := c.data
	i := c.pos
	if i >= len(d) || d[i] != '"' {
		return nil, false, errAvroRawJSON
	}
	i++
	start := i
	for i < len(d) {
		switch b := d[i]; {
		case b == '"':
			c.pos = i + 1
			return d[start:i], escaped, nil
		case b == '\\':
			escaped = true
			i++
			if i >= len(d) {
				return nil, false, errAvroRawJSON
			}
			switch d[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i++
			case 'u':
				if i+4 >= len(d) {
					return nil, false, errAvroRawJSON
				}
				for _, h := range d[i+1 : i+5] {
					if (h < '0' || h > '9') && (h < 'a' || h > 'f') && (h < 'A' || h > 'F') {
						return nil, false, errAvroRawJSON
					}
				}
				i += 5
			default:
				return nil, false, errAvroRawJSON
			}
		case b < 0x20:
			return nil, false, errAvroRawJSON
		default:
			i++
		}
	}
	return nil, false, errAvroRawJSON
}

// unescape decodes the string that starts at open and ends at the current
// position with goavro's decoder.
func (c *avroJSONCursor) unescape(open int, asBytes bool) (any, error) {
	codec := avroStringCodec
	if asBytes {
		codec = avroBytesCodec
	}
	v, rest, err := codec.NativeFromTextual(c.data[open:])
	if err != nil {
		return nil, err
	}
	if len(c.data)-len(rest) != c.pos {
		return nil, errAvroRawJSON
	}
	return v, nil
}

func (c *avroJSONCursor) text(asBytes bool) (any, error) {
	open := c.pos
	raw, escaped, err := c.scanString()
	if err != nil {
		return nil, err
	}
	if escaped {
		return c.unescape(open, asBytes)
	}
	return string(raw), nil
}

// scanNumber advances over a JSON number using encoding/json's grammar. isInt
// is false when the token has a fraction or an exponent.
func (c *avroJSONCursor) scanNumber() (token []byte, isInt, hasExponent bool, err error) {
	d := c.data
	i := c.pos
	start := i
	digits := func() int {
		n := 0
		for i < len(d) && d[i] >= '0' && d[i] <= '9' {
			i++
			n++
		}
		return n
	}
	if i < len(d) && d[i] == '-' {
		i++
	}
	switch {
	case i >= len(d):
		return nil, false, false, errAvroRawJSON
	case d[i] == '0':
		i++
	case d[i] >= '1' && d[i] <= '9':
		digits()
	default:
		return nil, false, false, errAvroRawJSON
	}
	isInt = true
	if i < len(d) && d[i] == '.' {
		i++
		if digits() == 0 {
			return nil, false, false, errAvroRawJSON
		}
		isInt = false
	}
	if i < len(d) && (d[i] == 'e' || d[i] == 'E') {
		i++
		if i < len(d) && (d[i] == '+' || d[i] == '-') {
			i++
		}
		if digits() == 0 {
			return nil, false, false, errAvroRawJSON
		}
		isInt, hasExponent = false, true
	}
	c.pos = i
	return d[start:i], isInt, hasExponent, nil
}

// checkFloat64Range rejects a number that encoding/json cannot represent as a
// float64.
func checkFloat64Range(token []byte, hasExponent bool) error {
	// A token of fewer than 309 characters without an exponent cannot overflow.
	if !hasExponent && len(token) < 309 {
		return nil
	}
	_, err := strconv.ParseFloat(string(token), 64)
	return err
}

// parseInteger parses an integer token that fits in the given number of bits.
func parseInteger(token []byte, bits int) (int64, bool) {
	v, err := strconv.ParseInt(string(token), 10, bits)
	return v, err == nil
}

func (c *avroJSONCursor) integer(kind avroKind) (any, error) {
	if b := c.data[c.pos]; b != '-' && (b < '0' || b > '9') {
		return nil, errAvroRawJSON
	}
	token, isInt, _, err := c.scanNumber()
	if err != nil {
		return nil, err
	}
	// goavro reads only the leading digits of a number with a fraction or an
	// exponent, which then fails the enclosing record, array or map. A token
	// beyond float64 range, which goavro rejects below a union, has an exponent
	// or at least 309 digits, and fails here either way.
	if !isInt {
		return nil, errAvroRawJSON
	}
	bits := 64
	if kind == avroInt || kind == avroTimeMillis || kind == avroDate {
		bits = 32
	}
	v, ok := parseInteger(token, bits)
	if !ok {
		return nil, errAvroRawJSON
	}
	switch kind {
	case avroInt:
		return int32(v), nil
	case avroLong:
		return v, nil
	case avroTimestampMillis:
		seconds := v / 1e3
		nanoseconds := (v - (seconds * 1e3)) * 1e6
		return time.Unix(seconds, nanoseconds).UTC(), nil
	case avroTimestampMicros:
		seconds := v / 1e6
		nanoseconds := (v - (seconds * 1e6)) * 1e3
		return time.Unix(seconds, nanoseconds).UTC(), nil
	case avroTimeMillis:
		return time.Duration(int32(v)) * time.Millisecond, nil
	case avroTimeMicros:
		return time.Duration(v) * time.Microsecond, nil
	case avroDate:
		return time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(int32(v))).UTC(), nil
	}
	return nil, errAvroRawJSON
}

func (c *avroJSONCursor) floating(isFloat32, inUnion bool) (any, error) {
	if c.data[c.pos] == 'n' {
		if c.literal("null") {
			return math.NaN(), nil
		}
		return nil, errAvroRawJSON
	}
	token, _, hasExponent, err := c.scanNumber()
	if err != nil {
		return nil, err
	}
	if inUnion {
		if err := checkFloat64Range(token, hasExponent); err != nil {
			return nil, err
		}
	}
	// goavro reads 1e999 and -1e999 as infinities. When more digits follow the
	// token, it leaves them unconsumed and the enclosing value fails.
	switch s := string(token); {
	case s == "1e999":
		return math.Inf(1), nil
	case s == "-1e999":
		return math.Inf(-1), nil
	case strings.HasPrefix(s, "1e999"), strings.HasPrefix(s, "-1e999"):
		return nil, errAvroRawJSON
	}
	if isFloat32 {
		f, err := strconv.ParseFloat(string(token), 32)
		return float32(f), err
	}
	return strconv.ParseFloat(string(token), 64)
}

func (c *avroJSONCursor) record(typ *avroType, inUnion bool) (any, error) {
	if err := c.open('{'); err != nil {
		return nil, err
	}
	defer func() { c.depth-- }()

	out := make(map[string]any, len(typ.fields))
	if !c.closeIfEmpty('}') {
		for {
			c.skipSpace()
			open := c.pos
			raw, escaped, err := c.scanString()
			if err != nil {
				return nil, err
			}
			var idx int
			var known bool
			if escaped {
				key, err := c.unescape(open, false)
				if err != nil {
					return nil, err
				}
				idx, known = typ.fieldIndex[key.(string)]
			} else {
				idx, known = typ.fieldIndex[string(raw)]
			}
			if !known {
				return nil, errAvroRawJSON
			}
			field := &typ.fields[idx]
			if _, dup := out[field.name]; dup {
				return nil, errAvroRawJSON
			}
			if err := c.consume(':'); err != nil {
				return nil, err
			}
			if out[field.name], err = c.value(field.typ, inUnion); err != nil {
				return nil, err
			}
			if done, err := c.next('}'); err != nil {
				return nil, err
			} else if done {
				break
			}
		}
	}

	if len(out) < len(typ.fields) {
		for i := range typ.fields {
			field := &typ.fields[i]
			if _, present := out[field.name]; present {
				continue
			}
			if !field.hasDefault {
				return nil, errAvroRawJSON
			}
			out[field.name] = field.def
		}
	}
	return out, nil
}

func (c *avroJSONCursor) array(typ *avroType, inUnion bool) (any, error) {
	if err := c.open('['); err != nil {
		return nil, err
	}
	defer func() { c.depth-- }()

	out := []any{}
	if c.closeIfEmpty(']') {
		return out, nil
	}
	for {
		v, err := c.value(typ.elem, inUnion)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
		if done, err := c.next(']'); err != nil {
			return nil, err
		} else if done {
			return out, nil
		}
	}
}

func (c *avroJSONCursor) mapValue(typ *avroType, inUnion bool) (any, error) {
	if err := c.open('{'); err != nil {
		return nil, err
	}
	defer func() { c.depth-- }()

	out := map[string]any{}
	if c.closeIfEmpty('}') {
		return out, nil
	}
	for {
		c.skipSpace()
		key, err := c.text(false)
		if err != nil {
			return nil, err
		}
		if _, dup := out[key.(string)]; dup {
			return nil, errAvroRawJSON
		}
		if err := c.consume(':'); err != nil {
			return nil, err
		}
		if out[key.(string)], err = c.value(typ.elem, inUnion); err != nil {
			return nil, err
		}
		if done, err := c.next('}'); err != nil {
			return nil, err
		} else if done {
			return out, nil
		}
	}
}

// union reads a union value and returns it the way goavro does: wrapped in a
// map keyed by the member name, or nil for the null member.
func (c *avroJSONCursor) union(plan *avroUnionPlan) (any, error) {
	wrap := func(m *avroMember, v any, err error) (any, error) {
		if err != nil {
			return nil, err
		}
		return map[string]any{m.name: v}, nil
	}
	switch b := c.data[c.pos]; {
	case b == 'n':
		if !c.literal("null") {
			return nil, errAvroRawJSON
		}
		if plan.hasNull {
			return nil, nil
		}
		if plan.nullAsNaN != nil {
			return wrap(plan.nullAsNaN, math.NaN(), nil)
		}
	case b == 't' || b == 'f':
		if m := plan.boolean; m != nil {
			v, err := c.boolean()
			return wrap(m, v, err)
		}
	case b == '"':
		if m := plan.text; m != nil {
			v, err := c.text(m.typ.kind == avroBytes)
			return wrap(m, v, err)
		}
	case b == '[':
		if m := plan.array; m != nil {
			v, err := c.array(m.typ, true)
			return wrap(m, v, err)
		}
	case b == '{':
		if m := plan.object; m != nil {
			if m.typ.kind == avroRecord {
				v, err := c.record(m.typ, true)
				return wrap(m, v, err)
			}
			v, err := c.mapValue(m.typ, true)
			return wrap(m, v, err)
		}
	case b == '-' || (b >= '0' && b <= '9'):
		return c.unionNumber(plan)
	}
	return nil, errAvroRawJSON
}

// unionNumber reads a JSON number into the first numeric member, in goavro's
// order, that accepts it.
func (c *avroJSONCursor) unionNumber(plan *avroUnionPlan) (any, error) {
	token, isInt, hasExponent, err := c.scanNumber()
	if err != nil {
		return nil, err
	}
	if err := checkFloat64Range(token, hasExponent); err != nil {
		return nil, err
	}
	wrap := func(m *avroMember, v any) (any, error) {
		return map[string]any{m.name: v}, nil
	}
	if m := plan.numbers[numberDouble]; m != nil {
		f, err := strconv.ParseFloat(string(token), 64)
		if err != nil {
			return nil, err
		}
		return wrap(m, f)
	}
	if m := plan.numbers[numberFloat]; m != nil {
		if f, err := strconv.ParseFloat(string(token), 32); err == nil {
			return wrap(m, float32(f))
		}
	}
	if !isInt {
		return nil, errAvroRawJSON
	}
	if m := plan.numbers[numberInt]; m != nil {
		if v, ok := parseInteger(token, 32); ok {
			return wrap(m, int32(v))
		}
	}
	if m := plan.numbers[numberLong]; m != nil {
		if v, ok := parseInteger(token, 64); ok {
			return wrap(m, v)
		}
	}
	return nil, errAvroRawJSON
}
