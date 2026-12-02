package message

import (
	"encoding/binary"
	"encoding/json"
	"strconv"
	"sync"
	"unicode/utf8"
)

// fastDecoder parses one JSON document into the generic tree encoding/json
// produces with UseNumber, without the reflection, the scanner state machine
// or the copy of the input that json.Decoder makes.
//
// It is exact by declining: it only finishes documents whose result it can
// reproduce, and reports false for everything else, including every malformed
// document, so the caller re-parses those with encoding/json and returns its
// value or its error. A declined document costs one wasted partial parse.
type fastDecoder struct {
	data []byte
	pos  int

	// Array elements are collected here, then copied out at their exact
	// length, so an array costs one allocation however long it is.
	stack []any

	// The number of keys the last object at each depth had. Messages on a
	// stream share a shape, so this sizes the next map correctly and saves
	// growing it. A wrong hint costs memory, never correctness.
	hints [fastDecodeHintDepth]int

	// Object keys repeat in every message of a stream. Reusing the string
	// saves an allocation per key.
	keys [fastDecodeKeySlots]string
}

const (
	fastDecodeHintDepth = 16
	fastDecodeMaxHint   = 128
	fastDecodeKeySlots  = 512
	fastDecodeMaxKeyLen = 48
	// encoding/json refuses documents nested past 10000. Leave anything deep to it.
	fastDecodeMaxDepth = 512
	// A stack that grew for one large array is not worth keeping for the next message.
	fastDecodeMaxPooledStack = 4096
)

const (
	swarOnes  = 0x0101010101010101
	swarHighs = 0x8080808080808080
)

var fastDecoderPool = sync.Pool{New: func() any { return &fastDecoder{} }}

// Small non-negative integers are common (indexes, counts, flags) and boxing
// a json.Number allocates. These are boxed once.
var smallJSONNumbers = func() (t [1000]any) {
	for i := range t {
		t[i] = json.Number(strconv.Itoa(i))
	}
	return
}()

func decodeJSONFast(raw []byte) (any, bool) {
	d := fastDecoderPool.Get().(*fastDecoder)
	d.data = raw
	d.pos = 0
	d.skipSpace()
	v, ok := d.value(0)
	if ok {
		d.skipSpace()
		// Anything after the document is encoding/json's to report.
		ok = d.pos == len(raw)
	}
	d.data = nil
	if !ok {
		// A decline can leave elements behind. A finished array clears its own.
		clear(d.stack)
	}
	if cap(d.stack) > fastDecodeMaxPooledStack {
		d.stack = nil
	} else {
		d.stack = d.stack[:0]
	}
	fastDecoderPool.Put(d)
	if !ok {
		return nil, false
	}
	return v, true
}

func (d *fastDecoder) skipSpace() {
	for d.pos < len(d.data) {
		switch d.data[d.pos] {
		case ' ', '\n', '\t', '\r':
			d.pos++
		default:
			return
		}
	}
}

func (d *fastDecoder) value(depth int) (any, bool) {
	if d.pos >= len(d.data) {
		return nil, false
	}
	switch c := d.data[d.pos]; {
	case c == '"':
		s, ok := d.str(false)
		return s, ok
	case c == '{':
		return d.object(depth)
	case c == '[':
		return d.array(depth)
	case c == '-' || (c >= '0' && c <= '9'):
		return d.number()
	case c == 't':
		return true, d.literal("true")
	case c == 'f':
		return false, d.literal("false")
	case c == 'n':
		return nil, d.literal("null")
	}
	return nil, false
}

func (d *fastDecoder) literal(lit string) bool {
	if len(d.data)-d.pos < len(lit) || string(d.data[d.pos:d.pos+len(lit)]) != lit {
		return false
	}
	d.pos += len(lit)
	return true
}

func (d *fastDecoder) number() (any, bool) {
	data := d.data
	start := d.pos
	i := start
	if data[i] == '-' {
		i++
	}
	switch {
	case i >= len(data):
		return nil, false
	case data[i] == '0':
		i++
	case data[i] >= '1' && data[i] <= '9':
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	default:
		return nil, false
	}
	integer := true
	if i < len(data) && data[i] == '.' {
		integer = false
		i++
		if i >= len(data) || data[i] < '0' || data[i] > '9' {
			return nil, false
		}
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}
	if i < len(data) && (data[i] == 'e' || data[i] == 'E') {
		integer = false
		i++
		if i < len(data) && (data[i] == '+' || data[i] == '-') {
			i++
		}
		if i >= len(data) || data[i] < '0' || data[i] > '9' {
			return nil, false
		}
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}
	d.pos = i
	if integer && i-start <= 3 && data[start] != '-' {
		n := 0
		for _, c := range data[start:i] {
			n = n*10 + int(c-'0')
		}
		return smallJSONNumbers[n], true
	}
	return json.Number(data[start:i]), true
}

// str parses the string literal at pos. Plain strings, which are nearly all of
// them, are copied out directly. One with an escape or invalid UTF-8 is handed
// to encoding/json on its own, which keeps its unescaping and its U+FFFD
// replacement without reimplementing either.
func (d *fastDecoder) str(key bool) (string, bool) {
	data := d.data
	start := d.pos + 1
	i := start
	plain := true
	ascii := true
scan:
	for {
		// Eight bytes at a time while none of them needs a decision: a quote,
		// a backslash, a control character or a byte of a multi-byte rune.
		// The tests can flag a word that has none of those, never the
		// reverse, and a flagged word is settled a byte at a time below.
		for len(data)-i >= 8 {
			w := binary.LittleEndian.Uint64(data[i:])
			quote := w ^ (swarOnes * '"')
			slash := w ^ (swarOnes * '\\')
			if ((quote-swarOnes)&^quote|(slash-swarOnes)&^slash|(w-swarOnes*0x20)&^w|w)&swarHighs != 0 {
				break
			}
			i += 8
		}
		// A window of bytes, so text that flags every word (non-ASCII prose)
		// is not tested twice per byte.
		for range 8 {
			if i >= len(data) {
				return "", false
			}
			switch c := data[i]; {
			case c == '"':
				break scan
			case c == '\\':
				plain = false
				i += 2
			case c < 0x20:
				return "", false
			default:
				if c >= utf8.RuneSelf {
					ascii = false
				}
				i++
			}
		}
	}
	d.pos = i + 1
	body := data[start:i]
	if plain && (ascii || utf8.Valid(body)) {
		if key && len(body) <= fastDecodeMaxKeyLen {
			return d.intern(body), true
		}
		return string(body), true
	}
	var s string
	if err := json.Unmarshal(data[start-1:i+1], &s); err != nil {
		return "", false
	}
	return s, true
}

func (d *fastDecoder) intern(b []byte) string {
	// FNV-1a. Keys are short.
	h := uint32(2166136261)
	for _, c := range b {
		h = (h ^ uint32(c)) * 16777619
	}
	slot := &d.keys[h%fastDecodeKeySlots]
	if *slot == string(b) {
		return *slot
	}
	s := string(b)
	*slot = s
	return s
}

func (d *fastDecoder) object(depth int) (any, bool) {
	if depth >= fastDecodeMaxDepth {
		return nil, false
	}
	d.pos++
	d.skipSpace()
	if d.pos < len(d.data) && d.data[d.pos] == '}' {
		// Not sized by the hint, or a wide object would make every empty one
		// after it allocate the same buckets.
		d.pos++
		return map[string]any{}, true
	}
	hint := 0
	if depth < fastDecodeHintDepth {
		hint = d.hints[depth]
	}
	m := make(map[string]any, hint)
	for {
		if d.pos >= len(d.data) || d.data[d.pos] != '"' {
			return nil, false
		}
		k, ok := d.str(true)
		if !ok {
			return nil, false
		}
		d.skipSpace()
		if d.pos >= len(d.data) || d.data[d.pos] != ':' {
			return nil, false
		}
		d.pos++
		d.skipSpace()
		v, ok := d.value(depth + 1)
		if !ok {
			return nil, false
		}
		m[k] = v
		d.skipSpace()
		if d.pos >= len(d.data) {
			return nil, false
		}
		switch d.data[d.pos] {
		case ',':
			d.pos++
			d.skipSpace()
		case '}':
			d.pos++
			if depth < fastDecodeHintDepth {
				d.hints[depth] = min(len(m), fastDecodeMaxHint)
			}
			return m, true
		default:
			return nil, false
		}
	}
}

func (d *fastDecoder) array(depth int) (any, bool) {
	if depth >= fastDecodeMaxDepth {
		return nil, false
	}
	d.pos++
	d.skipSpace()
	if d.pos < len(d.data) && d.data[d.pos] == ']' {
		d.pos++
		return []any{}, true
	}
	base := len(d.stack)
	for {
		v, ok := d.value(depth + 1)
		if !ok {
			return nil, false
		}
		d.stack = append(d.stack, v)
		d.skipSpace()
		if d.pos >= len(d.data) {
			return nil, false
		}
		switch d.data[d.pos] {
		case ',':
			d.pos++
			d.skipSpace()
		case ']':
			d.pos++
			out := make([]any, len(d.stack)-base)
			copy(out, d.stack[base:])
			clear(d.stack[base:])
			d.stack = d.stack[:base]
			return out, true
		default:
			return nil, false
		}
	}
}
