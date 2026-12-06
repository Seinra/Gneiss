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
// escapes, X'hex' blobs. Anything else fails closed.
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
