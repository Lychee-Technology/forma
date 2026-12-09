# Code, migration and proof burden per candidate

What each candidate would let Forma delete, what it would add, and what it would have
to prove. It builds on `inventory.md`. Nothing here was implemented in production code;
the amounts are judgments from reading `main@b239b7b` and from the size of the
prototype slices, not estimates of a schedule.

Two kinds of deletion are kept apart throughout:

- **Legacy compatibility:** code that exists to cope with a state the model can no
  longer be in. Deleting it loses nothing.
- **A current guarantee:** behaviour callers or operators rely on today. Deleting it
  is a contract change and needs the maintainer's decision.

## A, retain hybrid

Nothing is deleted. The work already approved stays as scoped:

- #954: stop a retained `eav_data` row from overriding a bound column on read. The
  oracle run reproduces this as the one silent divergence of the hybrid model
  (scenario "drift: point read returns the authoritative value").
- #955: detect retained rows and dual presence in `validate-schema-consistency`.
- #742: lossless backfill and activation for EAV-to-bound promotion.

A change the measurements suggest and that is independent of this decision: make the
EAV side of an update per-attribute instead of delete-and-reinsert. It cuts modified
rows per update from `2 + 2U` to about `2 + 2c` for `c` changed unbound attributes
without touching authority. It is not on `main` and was not measured here.

Proof burden: the existing one. Authority moves between tables on promotion, and every
reader must agree on which table wins during the move.

## B, canonical EAV with projected columns

Deletable as legacy compatibility:

- Retained-EAV handling and dual-presence detection (#954, #955 would not be needed).
- The data-moving half of promotion and demotion. Promotion becomes a column backfill;
  demotion becomes clearing a column. Neither deletes an authoritative value.
- `StorageHash`-driven unique-key rebuilds when an attribute changes storage.
- The bound/unbound type split in the CDC export (a bound `integer` exporting as
  `INTEGER`, an unbound one as `DOUBLE`).

Deletable only as a change to a current guarantee:

- #710 D2's metadata-only widening of an EAV integer to `numeric`. With typed columns
  the value moves from `value_bigint` to `value_double`, so the widening becomes a data
  migration or needs dual-column predicates. Keeping the untyped `value_numeric`
  instead keeps D2 but also keeps the ±2^53 limit on unbound bigints and dates, which
  disqualifies EAV as the sole authority for those types.

Added:

- Projection maintenance in every write path (create, update, unset, batch, upsert,
  claim, `mutate_where`): the same transaction writes the EAV row and the column.
- A projection state per binding (backfilling, active, draining) and a gate in every
  reader that pushes a predicate, sort, unique-key read or claim head onto a column.
  This is the same shape as the generation gate in `internal/schemaledger/gate.go`.
- A drift check and a rebuild tool. The prototype's are one statement per bound
  attribute.
- Typed `eav_data` DDL, a third value index, and the transform changes that go with it.

Kept, contrary to what the model seems to promise:

- Column slot ownership (`internal/schemaledger/ownership.go`). A reused slot still
  holds the previous attribute's values until it is cleared, and an index on it would
  return them. Ownership stops protecting data and starts protecting query results.

Migration: every existing row needs its bound values copied into `eav_data` and
`value_numeric` split into typed columns, once, before B can be authoritative. Parquet
is unaffected. Under `DEC-PREPROD-COMPAT` there is no production data to move, so this
is a rebuild of test and staging data.

Proof burden: that no reader uses an incomplete projection, and that every write path
maintains it. The first is new; the second replaces "every reader agrees which table
wins".

## C, JSONB document with projected columns

Deletable as legacy compatibility: everything listed for B, plus

- `eav_data` itself with its two value indexes, the delete-and-reinsert replace, the
  `JSON_AGG` whole-row read, and the pivot in the CDC export.
- The EAV integer-width census, the EAV date-image check, the float64-image fit checks
  and the scalar-under-list census, all of which guard the EAV value representation.
- The `SELECT DISTINCT row_id FROM eav_data` query anchor and the anchor choice.

Deletable only as a change to a current guarantee:

- **Index-assisted filtering of undeclared attributes.** Today any unbound attribute
  is filterable through the generic `eav_data` value indexes. In C an unbound filter
  scans the schema's documents unless the attribute is bound or, on PostgreSQL only,
  covered by GIN or an expression index. This is the largest functional loss and it is
  measured in `matrix.md` (queries `unindexed-two-attributes` and
  `unindexed-range-sort`).
- The per-entity size model. A document is bounded by DSQL's 1 MiB per value (after
  compression) and 2 MiB per row; an entity in A or B has no such bound.

Added:

- The same projection maintenance, state gate, drift check and rebuild as B.
- A document codec with exact numeric handling: integers and datetimes as JSON
  integers, read back without passing through float64. The prototype's is in
  `store_doc.go`.
- Predicate and sort rendering for document expressions, with a typed cast per value
  type, and a decision on how arrays of objects are filtered.
- A check that a stored document matches its schema, replacing the EAV censuses.
- A hot-leg and CDC export source that unnests the document.

Migration: every entity rewritten once as a document. Same remark on pre-production
data as B.

Proof burden: as B, plus that a whole-document rewrite under concurrent partial updates
loses nothing. On PostgreSQL the existing per-row advisory lock gives this (oracle
scenario "concurrent writers on different attributes of one row" passes). On DSQL it
rests on the row guard and on optimistic conflict detection of the single row, which
is not verified here.

## C-expr and J

C-expr removes the typed columns, the slot table, column ownership, binding encodings
and the projection gate altogether: an index is an expression index, and there is no
second copy to drift. That is the largest deletion of any candidate. It depends on
JSONB expression indexes working on Aurora DSQL, which AWS's documentation does not
state and this spike could not test. Until a live cluster settles it, C-expr is not
available on one of Forma's two engines.

J is a reference point for what PostgreSQL does without Forma's contract. It deletes
`change_log`, row locking, the unique-key table and the schema ledger, which are
guarantees, not compatibility. It is not a candidate.

## Runtime dependencies

None of the candidates adds a dependency. C and C-expr rely on JSONB, which Forma does
not use for entity data today; the DSQL questions that follow from that are in
`dsql-facts.md`.
