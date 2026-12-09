package backfill

import _ "embed"

// Schema is the append-only backfill journal migration applied to the primary
// (legacy) database.
//
//go:embed schema.sql
var Schema string
