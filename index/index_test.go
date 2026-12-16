package index

import (
	"errors"
	"reflect"
	"testing"

	"github.com/Seinra/gneiss/v2/records"

	berrors "github.com/Seinra/gneiss/v2/errors"
)

// The declaration registry is process-global: no t.Parallel anywhere in
// this file, unique (bucket, name) pairs per test, cleanup undefines.

func defFor(bucket, name string, unique bool) Definition {
	return Definition{
		Name:   name,
		Bucket: bucket,
		Unique: unique,
		Extract: func(records.Record) ([]string, error) {
			return []string{"v"}, nil
		},
	}
}

func TestBucketForTypeIdentity(t *testing.T) {
	for _, tc := range []string{"user", "orders", "gneiss.test/record", "idx"} {
		if got := BucketForType(tc); got != tc {
			t.Fatalf("BucketForType(%q) = %q, want identity", tc, got)
		}
	}
}

func TestNormalizeValues(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   []string
		want []string
	}{
		{"nil", nil, nil},
		{"empty", []string{}, nil},
		{"sorted", []string{"a", "b", "c"}, []string{"a", "b", "c"}},
		{"unsorted", []string{"b", "a", "c"}, []string{"a", "b", "c"}},
		{"dupes", []string{"b", "a", "b", "a"}, []string{"a", "b"}},
		{"single", []string{"x"}, []string{"x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeValues(tc.in); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("NormalizeValues(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestEncodeDecodeValuesRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		vals []string
	}{
		{"nil", nil},
		{"empty", []string{}},
		{"single", []string{"alpha"}},
		{"multi", []string{"a", "bb", "ccc"}},
		{"empty-string-value", []string{""}},
		{"unicode", []string{"río", "ñandú"}},
		{"slashes", []string{"a/b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := EncodeValues(tc.vals)
			if len(tc.vals) == 0 && raw != nil {
				t.Fatalf("EncodeValues(%q) = %x, want nil", tc.vals, raw)
			}
			got, err := DecodeValues(raw)
			if err != nil {
				t.Fatalf("DecodeValues(EncodeValues(%q)) error: %v", tc.vals, err)
			}
			want := tc.vals
			if len(want) == 0 {
				want = nil
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("round trip %q = %q", tc.vals, got)
			}
		})
	}
}

func TestDecodeValuesCorrupt(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"truncated-varint", []byte{0x80}},
		{"length-overrun", []byte{0x05, 'a', 'b'}},
		{"declared-empty-tail", []byte{0x01}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeValues(tc.raw); !errors.Is(err, berrors.ErrIdxCorrupt) {
				t.Fatalf("DecodeValues(%x) err = %v, want ErrIdxCorrupt", tc.raw, err)
			}
		})
	}
}

func TestDiffValues(t *testing.T) {
	for _, tc := range []struct {
		name     string
		old, new []string
		rm, add  []string
	}{
		{"both-empty", nil, nil, nil, nil},
		{"add-only", nil, []string{"a"}, nil, []string{"a"}},
		{"remove-only", []string{"a"}, nil, []string{"a"}, nil},
		{"disjoint", []string{"a"}, []string{"b"}, []string{"a"}, []string{"b"}},
		{"overlap", []string{"a", "b"}, []string{"b", "c"}, []string{"a"}, []string{"c"}},
		{"identical", []string{"a", "b"}, []string{"b", "a"}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm, add := DiffValues(tc.old, tc.new)
			if !reflect.DeepEqual(rm, tc.rm) || !reflect.DeepEqual(add, tc.add) {
				t.Fatalf("DiffValues(%q, %q) = (%q, %q), want (%q, %q)",
					tc.old, tc.new, rm, add, tc.rm, tc.add)
			}
		})
	}
}

func TestDefineValidationPanics(t *testing.T) {
	good := defFor("user", "by_val", false)
	for _, tc := range []struct {
		name string
		mute func(*Definition)
	}{
		{"empty-name", func(d *Definition) { d.Name = "" }},
		{"empty-bucket", func(d *Definition) { d.Bucket = "" }},
		{"reserved-root", func(d *Definition) { d.Bucket = RootBucket }},
		{"nil-extract", func(d *Definition) { d.Extract = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := good
			tc.mute(&d)
			defer func() {
				if recover() == nil {
					t.Fatalf("Define(%+v) did not panic", d)
				}
			}()
			Define(d)
		})
	}
}

func TestDefineLookupUndefine(t *testing.T) {
	const bucket, name = "user", "def-cycle"
	t.Cleanup(func() { Undefine(bucket, name) })

	if _, ok := Lookup(bucket, name); ok {
		t.Fatalf("Lookup before Define found a declaration")
	}
	Define(defFor(bucket, name, true))
	got, ok := Lookup(bucket, name)
	if !ok || !got.Unique || got.Name != name || got.Bucket != bucket || got.Extract == nil {
		t.Fatalf("Lookup after Define = %+v, %v", got, ok)
	}

	// Re-declare replaces (restart path): no panic, new extractor wins.
	replaced := defFor(bucket, name, false)
	Define(replaced)
	got, ok = Lookup(bucket, name)
	if !ok || got.Unique {
		t.Fatalf("re-Define did not replace: %+v, %v", got, ok)
	}

	// Sibling bucket is isolated.
	Define(defFor("orders", name, false))
	t.Cleanup(func() { Undefine("orders", name) })
	if defs := Definitions(bucket); len(defs) != 1 || defs[0].Name != name {
		t.Fatalf("Definitions(%q) = %+v, want exactly [%s]", bucket, defs, name)
	}

	Undefine(bucket, name)
	if _, ok := Lookup(bucket, name); ok {
		t.Fatalf("Lookup after Undefine found a declaration")
	}
	if defs := Definitions(bucket); len(defs) != 0 {
		t.Fatalf("Definitions(%q) after Undefine = %+v, want empty", bucket, defs)
	}
}

func TestSentinelsDistinct(t *testing.T) {
	for _, err := range []error{ErrIndexConflict, ErrNoSuchIndex, ErrRecordNotFound} {
		if err == nil {
			t.Fatalf("nil sentinel")
		}
	}
	if errors.Is(ErrIndexConflict, ErrNoSuchIndex) ||
		errors.Is(ErrIndexConflict, ErrRecordNotFound) ||
		errors.Is(ErrNoSuchIndex, ErrRecordNotFound) {
		t.Fatalf("sentinels must be distinct")
	}
}
