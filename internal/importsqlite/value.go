package importsqlite

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// Kind classifies a parsed SQL literal.
type Kind int

const (
	KindNull Kind = iota
	KindInt
	KindReal
	KindText
	KindBlob
)

// Value is one parsed SQL literal (D7: strings/strconv unquoting,
// ” escape, X'..' blobs, NULL/numbers).
type Value struct {
	K                     Kind
	IsNull, IsInt, IsReal bool
	IsText, IsBlob        bool
	I                     int64
	F                     float64
	S                     string
	B                     []byte
}

func mkValue(k Kind) Value {
	v := Value{K: k}
	switch k {
	case KindNull:
		v.IsNull = true
	case KindInt:
		v.IsInt = true
	case KindReal:
		v.IsReal = true
	case KindText:
		v.IsText = true
	case KindBlob:
		v.IsBlob = true
	}
	return v
}

// String renders the value in a stable debug form used by goldens.
func (v Value) String() string {
	switch v.K {
	case KindNull:
		return "null"
	case KindInt:
		return "i:" + strconv.FormatInt(v.I, 10)
	case KindReal:
		return "f:" + strconv.FormatFloat(v.F, 'g', -1, 64)
	case KindText:
		return "s:" + v.S
	case KindBlob:
		return "b:" + hex.EncodeToString(v.B)
	default:
		return "?"
	}
}

// ParseLiteral parses one SQL literal as emitted by .dump MODE_Insert
// quoting (shell.c.in:4560): NULL, integers, reals, 'text' with ”
// escapes, X'hex' blobs, and unistr('...') for text carrying control or
// non-ASCII characters (modern sqlite3 CLI: \uXXXX escapes, \\ for
// backslash, ” for quotes; anything else after a backslash is the
// same "invalid Unicode escape" refusal sqlite raises). Raw
// characters pass through (sqlite accepts raw non-ASCII/LF inside
// unistr; the dumper escapes controls as \u). Anything else fails
// closed.
func ParseLiteral(src string) (Value, error) {
	s := strings.TrimSpace(src)
	if s == "" {
		return Value{}, fmt.Errorf("importsqlite: empty literal")
	}
	if strings.EqualFold(s, "null") {
		return mkValue(KindNull), nil
	}
	if len(s) >= 3 && (s[0] == 'X' || s[0] == 'x') && s[1] == '\'' {
		if s[len(s)-1] != '\'' {
			return Value{}, fmt.Errorf("importsqlite: unterminated blob literal %q", src)
		}
		raw, err := hex.DecodeString(s[2 : len(s)-1])
		if err != nil {
			return Value{}, fmt.Errorf("importsqlite: bad blob literal %q: %v", src, err)
		}
		v := mkValue(KindBlob)
		v.B = raw
		return v, nil
	}
	if len(s) >= 8 && strings.EqualFold(s[:7], "unistr(") && s[len(s)-1] == ')' {
		return parseUnistr(s)
	}
	if s[0] == '\'' {
		if len(s) < 2 || s[len(s)-1] != '\'' {
			return Value{}, fmt.Errorf("importsqlite: unterminated text literal %q", src)
		}
		v := mkValue(KindText)
		v.S = strings.ReplaceAll(s[1:len(s)-1], "''", "'")
		return v, nil
	}
	if s[0] == '"' {
		if len(s) < 2 || s[len(s)-1] != '"' {
			return Value{}, fmt.Errorf("importsqlite: unterminated quoted literal %q", src)
		}
		v := mkValue(KindText)
		v.S = strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
		return v, nil
	}
	if strings.ContainsAny(s, ".eE") {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return Value{}, fmt.Errorf("importsqlite: bad numeric literal %q", src)
		}
		v := mkValue(KindReal)
		v.F = f
		return v, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return Value{}, fmt.Errorf("importsqlite: unsupported literal %q", src)
	}
	v := mkValue(KindInt)
	v.I = n
	return v, nil
}

// parseUnistr decodes a unistr('...') literal: ” quote escapes are
// resolved first (SQL layer), then \uXXXX → rune and \\ →
// backslash (unistr layer). Any other backslash escape fails closed
// with the same "invalid Unicode escape" refusal sqlite raises.
func parseUnistr(s string) (Value, error) {
	inner := strings.TrimSpace(s[len("unistr(") : len(s)-1])
	if len(inner) < 2 || inner[0] != '\'' || inner[len(inner)-1] != '\'' {
		return Value{}, fmt.Errorf("importsqlite: bad unistr literal %q", s)
	}
	body := strings.ReplaceAll(inner[1:len(inner)-1], "''", "'")
	var b strings.Builder
	b.Grow(len(body))
	for i := 0; i < len(body); {
		c := body[i]
		if c != '\\' {
			b.WriteByte(c)
			i++
			continue
		}
		if i+1 >= len(body) {
			return Value{}, fmt.Errorf("importsqlite: invalid Unicode escape in %q", s)
		}
		e := body[i+1]
		switch e {
		case '\\':
			b.WriteByte('\\')
			i += 2
		case 'u':
			if i+6 > len(body) {
				return Value{}, fmt.Errorf("importsqlite: invalid Unicode escape in %q", s)
			}
			n, err := strconv.ParseUint(body[i+2:i+6], 16, 32)
			if err != nil {
				return Value{}, fmt.Errorf("importsqlite: invalid Unicode escape in %q", s)
			}
			b.WriteRune(rune(n))
			i += 6
		default:
			return Value{}, fmt.Errorf("importsqlite: invalid Unicode escape in %q", s)
		}
	}
	v := mkValue(KindText)
	v.S = b.String()
	return v, nil
}
