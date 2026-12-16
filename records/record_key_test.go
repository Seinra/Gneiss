package records

import "testing"

// Key is the single canonical engine storage key for a record.
func TestRecordKey(t *testing.T) {
	rec := fixedRecordSeed([]byte("payload"))
	if got := string(rec.Key()); got != rec.ID.String() {
		t.Fatalf("Key() = %q, want ULID string %q", got, rec.ID.String())
	}
	if len(rec.Key()) != 26 {
		t.Fatalf("len(Key()) = %d, want 26", len(rec.Key()))
	}
	other := fixedRecordSeed([]byte("other"))
	other.ID[0] ^= 0xff
	if string(rec.Key()) == string(other.Key()) {
		t.Fatalf("distinct records share Key() %q", rec.Key())
	}
}
