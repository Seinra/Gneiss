package records

// Key returns the engine storage key for a record: its ULID in canonical
// string form (26 bytes, time-ordered). One canonical derivation avoids
// every caller inventing its own key format.
func (r Record) Key() []byte {
	return []byte(r.ID.String())
}
