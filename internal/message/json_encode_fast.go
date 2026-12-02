package message

import (
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"sync"
	"unicode/utf8"
)

// fastEncoder serialises the generic trees that JSON decoding, bloblang and jq
// leave in a structured message without going through reflection. It only
// writes documents whose encoding/json output it can reproduce byte for byte,
// and reports false for everything else so the caller can fall back.
type fastEncoder struct {
	buf  []byte
	keys []string
	// How far into keys this document reached, so only that much is cleared
	// before the encoder goes back to the pool.
	keysUsed int
}

var fastEncoderPool = sync.Pool{New: func() any { return &fastEncoder{buf: make([]byte, 0, 1024)} }}

// Buffers that grew for one large document are not worth keeping for the next.
const (
	fastEncoderMaxPooledBuf  = 1 << 20
	fastEncoderMaxPooledKeys = 4096
)

func encodeJSONFast(d any) ([]byte, bool) {
	e := fastEncoderPool.Get().(*fastEncoder)
	e.buf = e.buf[:0]
	e.keys = e.keys[:0]
	ok := e.value(d, 0)
	var out []byte
	if ok {
		out = make([]byte, len(e.buf))
		copy(out, e.buf)
	}
	if cap(e.buf) <= fastEncoderMaxPooledBuf && cap(e.keys) <= fastEncoderMaxPooledKeys {
		// Drop the references to this document's keys, and no more than that:
		// clearing the whole capacity would cost every later document.
		clear(e.keys[:e.keysUsed])
		e.keysUsed = 0
		fastEncoderPool.Put(e)
	}
	return out, ok
}

// encoding/json fails past a depth it treats as a cycle. Leave anything
// approaching that to it.
const fastEncoderMaxDepth = 512

func (e *fastEncoder) value(v any, depth int) bool {
	switch t := v.(type) {
	case nil:
		e.buf = append(e.buf, "null"...)
	case string:
		return e.str(t)
	case json.Number:
		if !isValidJSONNumber(string(t)) {
			return false
		}
		e.buf = append(e.buf, t...)
	case bool:
		if t {
			e.buf = append(e.buf, "true"...)
		} else {
			e.buf = append(e.buf, "false"...)
		}
	case map[string]any:
		if t == nil || depth >= fastEncoderMaxDepth {
			return false
		}
		return e.object(t, depth)
	case []any:
		if t == nil || depth >= fastEncoderMaxDepth {
			return false
		}
		e.buf = append(e.buf, '[')
		for i, elem := range t {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if !e.value(elem, depth+1) {
				return false
			}
		}
		e.buf = append(e.buf, ']')
	case int64:
		e.buf = strconv.AppendInt(e.buf, t, 10)
	case int:
		e.buf = strconv.AppendInt(e.buf, int64(t), 10)
	case uint64:
		e.buf = strconv.AppendUint(e.buf, t, 10)
	case float64:
		return e.float(t)
	default:
		return false
	}
	return true
}

func (e *fastEncoder) object(m map[string]any, depth int) bool {
	// Keys for every open object share one slice. A nested object appends past
	// this one's range and truncates back, so index rather than hold a subslice.
	base := len(e.keys)
	for k := range m {
		e.keys = append(e.keys, k)
	}
	end := len(e.keys)
	e.keysUsed = max(e.keysUsed, end)
	slices.Sort(e.keys[base:end])

	e.buf = append(e.buf, '{')
	for i := base; i < end; i++ {
		if i > base {
			e.buf = append(e.buf, ',')
		}
		k := e.keys[i]
		if !e.str(k) {
			return false
		}
		e.buf = append(e.buf, ':')
		if !e.value(m[k], depth+1) {
			return false
		}
	}
	e.buf = append(e.buf, '}')
	e.keys = e.keys[:base]
	return true
}

// str writes strings whose escaping is the same in every encoding/json
// release: printable ASCII, the short escapes for quote, backslash, newline,
// carriage return and tab, and valid multi-byte UTF-8. Other control
// characters, invalid UTF-8 and U+2028/U+2029 have been escaped differently
// across releases, so those are left to the standard library.
func (e *fastEncoder) str(s string) bool {
	e.buf = append(e.buf, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			e.buf = append(e.buf, s[start:i]...)
			switch b {
			case '"', '\\':
				e.buf = append(e.buf, '\\', b)
			case '\n':
				e.buf = append(e.buf, '\\', 'n')
			case '\r':
				e.buf = append(e.buf, '\\', 'r')
			case '\t':
				e.buf = append(e.buf, '\\', 't')
			default:
				return false
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if (r == utf8.RuneError && size == 1) || r == '\u2028' || r == '\u2029' {
			return false
		}
		i += size
	}
	e.buf = append(e.buf, s[start:]...)
	e.buf = append(e.buf, '"')
	return true
}

func (e *fastEncoder) float(f float64) bool {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return false
	}
	// The ES6 number formatting encoding/json uses.
	abs := math.Abs(f)
	format := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	e.buf = strconv.AppendFloat(e.buf, f, format, -1, 64)
	if format == 'e' {
		// e-09 to e-9
		if n := len(e.buf); n >= 4 && e.buf[n-4] == 'e' && e.buf[n-3] == '-' && e.buf[n-2] == '0' {
			e.buf[n-2] = e.buf[n-1]
			e.buf = e.buf[:n-1]
		}
	}
	return true
}

// isValidJSONNumber reports whether s is a number literal under the JSON
// grammar. encoding/json writes a json.Number verbatim when it is and treats
// anything else specially.
func isValidJSONNumber(s string) bool {
	i := 0
	if i < len(s) && s[i] == '-' {
		i++
	}
	switch {
	case i >= len(s):
		return false
	case s[i] == '0':
		i++
	case s[i] >= '1' && s[i] <= '9':
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	default:
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return false
		}
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return false
		}
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	return i == len(s)
}
