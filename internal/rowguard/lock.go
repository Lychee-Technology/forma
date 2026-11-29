package rowguard

import (
	"hash/fnv"

	"github.com/google/uuid"
)

// VersionLockKey is the PostgreSQL engine's per-row write lock: the
// single-bigint pg_advisory_xact_lock key of (schemaID, rowID) every writer
// of the row takes (internal's lockRowVersion). It lives here so a tool
// that writes entity rows outside the repository, such as
// backfill-promotion (#742), takes the same lock. The single-bigint
// keyspace is disjoint from the (int4, int4) form the per-schema CDC lock
// and the promotion fence use, so colliding with those is impossible by
// construction; a hash collision between two distinct rows only serializes
// two unrelated writes, a latency curiosity, never a correctness issue.
func VersionLockKey(schemaID int16, rowID uuid.UUID) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte{byte(uint16(schemaID) >> 8), byte(uint16(schemaID))})
	_, _ = h.Write(rowID[:])
	return int64(h.Sum64())
}
