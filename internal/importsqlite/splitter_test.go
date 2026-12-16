package importsqlite_test

import (
	"strings"
	"testing"

	"github.com/Seinra/gneiss/v2/internal/importsqlite"
)

func splitAll(t *testing.T, src string) []importsqlite.Statement {
	t.Helper()
	stmts, err := importsqlite.SplitAll(strings.NewReader(src))
	if err != nil {
		t.Fatalf("SplitAll: %v", err)
	}
	return stmts
}

func TestSplitterCanonicalDump(t *testing.T) {
	stmts := splitAll(t, "PRAGMA foreign_keys=OFF;\nBEGIN TRANSACTION;\nINSERT INTO \"users\" VALUES(1,'ada');\nCOMMIT;\n")
	if len(stmts) != 4 {
		t.Fatalf("got %d statements, want 4: %#v", len(stmts), stmts)
	}
	if stmts[0].Text != "PRAGMA foreign_keys=OFF" || stmts[0].Line != 1 {
		t.Fatalf("stmt0 = %#v", stmts[0])
	}
	if stmts[2].Text != "INSERT INTO \"users\" VALUES(1,'ada')" || stmts[2].Line != 3 {
		t.Fatalf("stmt2 = %#v", stmts[2])
	}
}

func TestSplitterSemicolonInsideStringNotSplit(t *testing.T) {
	stmts := splitAll(t, "INSERT INTO t VALUES('a;b');\nINSERT INTO t VALUES('c');\n")
	if len(stmts) != 2 {
		t.Fatalf("got %d statements, want 2", len(stmts))
	}
	if stmts[0].Text != "INSERT INTO t VALUES('a;b')" {
		t.Fatalf("stmt0 = %q", stmts[0].Text)
	}
}

func TestSplitterCommentsIgnored(t *testing.T) {
	src := "-- leading comment;\n" +
		"INSERT INTO t VALUES('x'); -- trailing;\n" +
		"/* block; comment */ INSERT INTO t VALUES('y');\n"
	stmts := splitAll(t, src)
	if len(stmts) != 2 {
		t.Fatalf("got %d statements, want 2: %#v", len(stmts), stmts)
	}
	if stmts[0].Line != 2 || stmts[1].Line != 3 {
		t.Fatalf("lines = %d,%d, want 2,3", stmts[0].Line, stmts[1].Line)
	}
}

func TestSplitterCommentMarkersInsideStringsKept(t *testing.T) {
	stmts := splitAll(t, "INSERT INTO t VALUES('-- /* not a comment */');\n")
	if len(stmts) != 1 {
		t.Fatalf("got %d statements, want 1", len(stmts))
	}
}

func TestSplitterEscapedQuotes(t *testing.T) {
	stmts := splitAll(t, "INSERT INTO t VALUES('it''s; ok', \"a\"\"b\");\n")
	if len(stmts) != 1 {
		t.Fatalf("got %d statements, want 1: %#v", len(stmts), stmts)
	}
}

func TestSplitterEmptyStatementsSkipped(t *testing.T) {
	stmts := splitAll(t, ";\n;\nINSERT INTO t VALUES(1);\n;\n")
	if len(stmts) != 1 {
		t.Fatalf("got %d statements, want 1", len(stmts))
	}
}

func TestSplitterUnterminatedStringFailsClosed(t *testing.T) {
	_, err := importsqlite.SplitAll(strings.NewReader("INSERT INTO t VALUES('oops);\n"))
	if err == nil {
		t.Fatal("want error for unterminated string, got nil")
	}
}

func TestSplitterNoTrailingSemicolon(t *testing.T) {
	stmts := splitAll(t, "INSERT INTO t VALUES(1)")
	if len(stmts) != 1 || stmts[0].Text != "INSERT INTO t VALUES(1)" {
		t.Fatalf("stmts = %#v", stmts)
	}
}

func TestParseLiteralTable(t *testing.T) {
	tests := []struct {
		name  string
		src   string
		check func(t *testing.T, v importsqlite.Value)
	}{
		{"null", "NULL", func(t *testing.T, v importsqlite.Value) {
			if !v.IsNull {
				t.Fatalf("not null: %#v", v)
			}
		}},
		{"null-lower", "null", func(t *testing.T, v importsqlite.Value) {
			if !v.IsNull {
				t.Fatalf("not null: %#v", v)
			}
		}},
		{"int", "42", func(t *testing.T, v importsqlite.Value) {
			if !v.IsInt || v.I != 42 {
				t.Fatalf("not 42: %#v", v)
			}
		}},
		{"negative-int", "-7", func(t *testing.T, v importsqlite.Value) {
			if !v.IsInt || v.I != -7 {
				t.Fatalf("not -7: %#v", v)
			}
		}},
		{"real", "9.5", func(t *testing.T, v importsqlite.Value) {
			if !v.IsReal || v.F != 9.5 {
				t.Fatalf("not 9.5: %#v", v)
			}
		}},
		{"real-exp", "1e3", func(t *testing.T, v importsqlite.Value) {
			if !v.IsReal || v.F != 1000 {
				t.Fatalf("not 1e3: %#v", v)
			}
		}},
		{"text", "'ada'", func(t *testing.T, v importsqlite.Value) {
			if !v.IsText || v.S != "ada" {
				t.Fatalf("not ada: %#v", v)
			}
		}},
		{"text-escape", "'o''brien'", func(t *testing.T, v importsqlite.Value) {
			if !v.IsText || v.S != "o'brien" {
				t.Fatalf("bad unquote: %#v", v)
			}
		}},
		{"text-empty", "''", func(t *testing.T, v importsqlite.Value) {
			if !v.IsText || v.S != "" {
				t.Fatalf("not empty: %#v", v)
			}
		}},
		{"blob", "X'0102FF'", func(t *testing.T, v importsqlite.Value) {
			if !v.IsBlob || len(v.B) != 3 || v.B[0] != 0x01 || v.B[2] != 0xFF {
				t.Fatalf("bad blob: %#v", v)
			}
		}},
		{"blob-empty", "X''", func(t *testing.T, v importsqlite.Value) {
			if !v.IsBlob || len(v.B) != 0 {
				t.Fatalf("bad empty blob: %#v", v)
			}
		}},
		{"unistr-lf", `unistr('A\u000aB')`, func(t *testing.T, v importsqlite.Value) {
			if !v.IsText || v.S != "A\nB" {
				t.Fatalf("bad unistr lf: %#v", v)
			}
		}},
		{"unistr-eacute", `unistr('\u00e9')`, func(t *testing.T, v importsqlite.Value) {
			if !v.IsText || v.S != "é" {
				t.Fatalf("bad unistr e-acute: %#v", v)
			}
		}},
		{"unistr-backslash", `unistr('C:\\U')`, func(t *testing.T, v importsqlite.Value) {
			if !v.IsText || v.S != `C:\U` {
				t.Fatalf("bad unistr backslash: %#v", v)
			}
		}},
		{"unistr-quote", `unistr('q''q')`, func(t *testing.T, v importsqlite.Value) {
			if !v.IsText || v.S != "q'q" {
				t.Fatalf("bad unistr quote: %#v", v)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := importsqlite.ParseLiteral(tt.src)
			if err != nil {
				t.Fatalf("ParseLiteral(%q): %v", tt.src, err)
			}
			tt.check(t, v)
		})
	}
}

func TestParseLiteralErrorsFailClosed(t *testing.T) {
	for _, src := range []string{"", "X'0'", "X'ZZ'", "CURRENT_TIMESTAMP", "'unterminated", "12abc"} {
		t.Run("bad/"+src, func(t *testing.T) {
			if _, err := importsqlite.ParseLiteral(src); err == nil {
				t.Fatalf("ParseLiteral(%q): want error, got nil", src)
			}
		})
	}
}
