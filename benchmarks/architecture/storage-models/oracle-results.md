# Oracle results and semantic limits

The oracle is an in-memory logical model that shares no code with any candidate
(`oracle.go`). It is used twice: a scenario suite on 2,000 entities
(`results/correctness.json`, 421 checks), and a verification at the end of every
measured cell, which compares point reads, query results and a full export with the
oracle after all writes. Counts per candidate and every non-passing scenario are in
`matrix.md`.

## Result

No measured cell reported an oracle mismatch (`matrix.md`, last column of each storage
table). In the scenario suite every candidate agrees with the oracle on create, read,
update, unset, delete, unique-key conflicts, lists and arrays of objects, exact int64,
float, datetime and text values, atomic batches with rollback, eight concurrent writers
on one entity, every query, and a full export. The exceptions are below. Each is
explained; none is unexplained.

## Divergences

**A, hybrid: a retained EAV row overrides a bound column on read.** With a stale
`eav_data` row present for a column-bound attribute, the point read returns the stale
value and the indexed query uses the column, so the two disagree. Nothing in the store
reports it. This is the defect #954 fixes and #955 detects, reproduced by the slice
because it mirrors production's read path. A has no second authoritative copy, so there
is nothing to rebuild from ("drift: rebuild" is UNSUPPORTED).

**A, hybrid: an unbound bigint beyond ±2^53.** The EAV numeric slot holds a float64
image. The production path refuses such a value with an explicit error (REFUSED, nothing
written), which is a contract limit, not a loss. The hand-written slice has no such
check and stores a wrong number (two MISMATCH rows for A-slice); that is a property of
the slice and shows what the validation layer protects. The same attribute bound to a
`bigint` column is exact. A value's accepted range therefore depends on its binding.

**A, hybrid: unset of an array of objects is refused** by validation. A contract limit
unrelated to storage; the slices accept it.

**B and C: a corrupted projection makes an indexed query wrong.** After the harness
overwrites one projected column behind the store's back, a query filtered on that column
returns a row it should not. Point reads and exports stay correct because they read the
authority. Both candidates' drift check finds the row, and the rebuild repairs it. So
the failure is detectable and recoverable, unlike A's, but it is silent until someone
runs the check: a query never compares a column with the authority.

**C-expr and J** keep one copy of each value. There is no drift to inject.

## Semantic limits that follow

| | A hybrid | B canonical EAV | C document + columns |
|---|---|---|---|
| Authority for a value | the column if bound, else EAV; moves on promotion | EAV, always | the document, always |
| Exact int64 | bound only; unbound limited to ±2^53 | exact, needs typed EAV columns | exact, needs a number-preserving codec |
| Silent wrong read possible | yes, retained EAV row (until #954) | no | no |
| Silent wrong query possible | no: the column is the authority | yes, if a projection drifts | yes, if a projection drifts |
| Drift detectable and repairable | detectable (#955); repair needs a human decision on which copy wins | yes, mechanical | yes, mechanical |
| Promotion | moves authority (#742) | backfill a column; nothing deleted | backfill a column; nothing deleted |
| Filter on an undeclared attribute | generic index | generic index | scan |
| Entity size bound | per-transaction limits only | per-transaction limits only | 1 MiB per document on DSQL |

Not covered by the oracle: the federated hot leg, CDC export through Forma's own
exporter, claim groups, `mutate_where`, soft-delete visibility, and anything on Aurora
DSQL. The export measured here is a stream of whole entities into a DuckDB appender, not
Forma's CDC pipeline.
