# Measurement protocol

Written before any performance number was taken, and committed ahead of the results.
A change made after measurement started is listed under "Amendments" at the end, with
its reason. The decision gates are the ones proposed in #956, unchanged.

## Pinned inputs

| Input | Value |
|---|---|
| Forma commit | `main@b239b7bd3e956ecf4e85444e45fc39b0c0130b8d` |
| PostgreSQL | 16.16, image `postgres@sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a` |
| Go | 1.26.0 (`GOTOOLCHAIN=go1.26.0+auto`) |
| pgx | v5.8.0, default exec mode (prepared-statement cache) |
| DuckDB | duckdb-go v2.20000.0, used only as the Parquet writer of the export |
| Dataset seed | 956 |
| Host | Intel i7-8700K (6 cores, 12 threads), 16 GB RAM, Linux 7.0.14 LXC container, Docker 29.10.1 on ZFS |
| Aurora DSQL | not used; see `dsql-facts.md` |

Server parameters that differ from the image defaults: `shared_buffers=2GB`,
`max_wal_size=16GB`, `checkpoint_timeout=30min`, `work_mem=16MB`,
`maintenance_work_mem=1GB`, `max_connections=100`, `track_io_timing=on`,
`shared_preload_libraries=pg_stat_statements` with `track_utility=off`, and the two
below.

### Two settings forced by the host, and what they cost

**`synchronous_commit=off` for every cell except the durability control.** The host's
storage is a ZFS pool on spinning disks. `pg_test_fsync` in the container measured
about 25 `fdatasync` calls per second, 40 ms each. With synchronous commit every
single-row write would take 40 ms in every candidate and the storage models would be
indistinguishable. With it off, WAL is still generated and counted; only the wait for
the flush is removed. Write latencies in the matrix are therefore the CPU and
buffer-management cost of a write, not its durable commit latency. A control run with
`synchronous_commit=on` records the commit floor on this host.

**`full_page_writes=off`.** With it on, WAL volume per operation is dominated by 8 KiB
page images whose number depends on which pages a workload happens to touch first after
a checkpoint, that is, on workload order. With it off, WAL bytes are the logical record
volume, which is reproducible and is the write-volume proxy the report uses. What the
page images would have told us is reported instead as `shared_blocks_dirtied_per_op`,
from `pg_stat_statements`.

Neither setting is appropriate for production. Both apply equally to every candidate.

## Candidates

All contract-complete candidates start from Forma's own `init-db`, so `change_log`, the
unique-key table and its state table, and every default and declared index on
`entity_main` are the production DDL. One logical schema `ent` (schema id 100) per
database.

- **A-prod.** Current hybrid model through `factory.NewEntityManagerWithConfigContext`
  on the PostgreSQL engine, federated tier off. The real path.
- **A-slice.** The same tables written by hand-written SQL in the statement shapes of
  the production path: per-row advisory lock, READ COMMITTED, `MAX(changed_at)` read,
  unnest unique-key reservation, single-row `entity_main` insert, multi-row
  `eav_data` insert, `change_log` upsert; whole-row read through `LEFT JOIN LATERAL`
  with `JSON_AGG`; update as delete of all known attribute ids followed by reinsert of
  every unbound value; hard delete with a `change_log` tombstone.
- **B, canonical EAV.** Every business value is authoritative in `eav_data`, which is
  recreated with typed value columns `value_text`, `value_bigint`, `value_double` and
  one partial value index per column (three, where A has two). The `entity_main`
  columns of bound attributes are a projection written in the same transaction. An
  update writes only the attributes that changed. Reads rebuild the entity from
  `eav_data` alone.
- **C, JSONB document with typed projection.** `entity_main` gets a `doc JSONB` column
  holding the whole entity; `eav_data` is dropped. The typed columns and their indexes
  are kept exactly as in A and are written in the same transaction. Reads use the
  document alone. An update rewrites the document.
- **C-expr.** The document without typed columns: a narrow `entity_main` with native
  expression indexes for the two declared indexes and a unique expression index for
  the unique key. It keeps the row lock and `change_log`. PostgreSQL-only until a live
  cluster shows JSONB expression indexes work on DSQL.
- **J, plain PostgreSQL JSONB reference.** One table `(id, doc)`, the same expression
  indexes plus a GIN `jsonb_path_ops` index, single-statement writes. No `change_log`,
  no row lock, no unique-key table, no schema ledger. It does not carry Forma's
  contract and is reported apart from the candidates.

Choices that favour or handicap a candidate, stated so they can be challenged:

- B gets per-attribute diff writes; A keeps production's delete-and-reinsert. A hybrid
  model with diff writes is a possible improvement of A that is not on `main`; its
  modified-row count is derived in the report as `[Model]`, not measured.
- B's typed columns are a schema change that conflicts with #710 D2 (metadata-only
  integer-to-numeric widening relies on both living in `value_numeric`).
- A, B and C carry the same ten default indexes and two declared indexes on
  `entity_main`. C-expr and J carry only the indexes the queries need.
- The slices send `LIMIT` as a literal. A-prod sends it as a parameter.

## Dataset

Deterministic from `(seed, entity index, attribute id)`. Row ids are UUIDv7-shaped and
rise with the entity index. Twelve core attributes are always populated: `tenant`
(100 values), `status` (5), `due_at`, `amount`, `ext_key` (unique), `owner`,
`priority`, `active`, `region`, `seq`, `score`, `grade`. The first `bound` of them
carry a column binding. The remaining attributes `x000…` cycle through text, bigint,
numeric, datetime, bool and uuid; `x000` and `x001` are always populated and the rest
with probability `density`. Declared indexes: `(status, due_at)` and
`(tenant, amount)`. Unique key: `(tenant, ext_key)`.

Bulk load uses `COPY` with secondary indexes dropped and recreated from their own
definitions, then `VACUUM (ANALYZE)` and `CHECKPOINT`. Loaded rows have a non-zero
`change_log.flushed_at`, the steady state in which only recent writes are unflushed.
Load time is recorded but is not a compared metric.

## Matrix

Core, every combination: candidates {A-slice, B, C, C-expr, J} × attributes
{20, 50, 100} × entities {100k, 1M} × 3 repetitions, at `bound=8`, `density=0.5`, no
arrays, uniform values. A-prod runs the 100k cells only: it shares A-slice's physical
layout and exists to calibrate the slice against the real path.

One factor at a time, at 50 attributes and 100k entities, 3 repetitions, the five
slice candidates: `density` 0.1 and 0.9; `bound` 4 and 12; arrays on (a list of text
and an array of two-field objects); skewed values and operation targets.

Durability control: 50 attributes, 100k, `synchronous_commit=on`, one repetition,
point reads plus 200 creates and 200 one-attribute updates.

10M entities is not run on this host and is reported as a gap.

A repetition is independent: a new container with an empty data directory, a fresh
load, and its own run of every workload.

If the matrix does not finish, cells are dropped in this order, decided now: 1M with
100 attributes falls to one repetition; then 1M with 50 attributes falls to one
repetition; then the factor cells fall to one repetition. Every dropped cell is listed
in the report.

## Workloads in a cell

In this order, from a freshly loaded and restarted server:

1. Table and index sizes.
2. Cold reads: after a server restart, 200 point reads and 5 executions of each
   query. The restart empties `shared_buffers`; the host page cache and ZFS ARC cannot
   be dropped from inside this container, so "cold" means cold PostgreSQL buffers only.
3. Warm reads, one client: 2,000 point reads; each query up to 100 times or 20 s.
4. Writes, one client, so server-side counts divide exactly by the operation count:
   update of 1 bound attribute, of 1 unbound attribute, of 5 mixed, of 20; unset of 1
   unbound attribute; create; atomic batch create of 50; delete.
5. Concurrency: 16 clients for 20 s, 70% point read, 20% five-attribute update, 10%
   indexed query.
6. Oracle verification: point reads of every row any workload touched plus 500 others,
   and 15 query executions, compared with the oracle.
7. Export: every live entity streamed into a DuckDB appender and written as Parquet;
   then a second, unmeasured pass compares every exported entity with the oracle.
8. Binding change: bind `x001` to `bigint_03` (promote), rebuild all projections, unbind
   (demote).

Queries, each with a page of 20, a total count and hydration of the page:

| Name | Filter | Sort | Served by |
|---|---|---|---|
| indexed-eq-range-sort | `status = ? AND due_at >= ?` | `due_at` | declared index |
| indexed-eq-sort-desc | `tenant = ?` | `amount DESC` | declared index |
| unindexed-two-attributes | `x000 = ? AND x001 >= 5000` | row id | no declared index |
| mixed-bound-and-unbound | `status = ? AND x000 = ?` | `due_at` | declared index plus an unbound filter |
| unindexed-range-sort | `x001 >= ?` | `x001 DESC` | no declared index |

The exact SQL each candidate sent is recorded per workload in the result files of
repetition 1, as `pg_stat_statements` normalized it.

## Metrics

- Client latency p50, p95, p99 and maximum; throughput.
- Per operation, from `pg_stat_statements` over the workload: statements, rows
  modified in total and by table, shared blocks hit, read and dirtied, server
  execution time.
- WAL bytes per operation from the WAL insert position.
- Container CPU time per operation and peak memory, from the container's cgroup.
- Heap, TOAST and index bytes and exact row counts per table.
- Failed operations in the concurrent workload.

Not measured, and why: an abort or retry rate comparable to DSQL's. The PostgreSQL
engine path serialises writers on a row with an advisory lock, so there are no
serialization failures to count. On DSQL every candidate here writes the row's
`entity_main` row (and guard row) on every update, so two concurrent writers to one
entity conflict in all of them; the candidates differ in the work a retry repeats, which
the modified-row and WAL figures show. This is a `[Model]` statement.

## Oracle

`oracle.go` is an in-memory logical model: the generated dataset plus an overlay of
whole logical entities. It imports nothing from Forma's storage or transform packages
and shares no code with any candidate. Two uses:

- `correctness`: about 75 scenarios per candidate on 2,000 entities with all twelve
  core attributes bound and arrays on. Each write is applied to the store and the
  oracle; outcome class and resulting state are compared. Results are PASS, MISMATCH
  (silent divergence), REFUSED (an error outside the contract, nothing written),
  UNSUPPORTED or ERROR.
- Every `bench` cell ends with the verification in steps 6 and 7.

## Decision gates (from #956)

- Correctness is mandatory: zero unexplained oracle mismatches, no silent loss, no
  weakened transactional or validation contract.
- A candidate must show a material advantage over A: at least 25% improvement in one
  primary measured cost or performance dimension, or a concrete, evidenced reduction in
  authority or migration complexity, with the trade-offs explained.
- No more than 15% regression in representative indexed lookup or write p95 or
  throughput; an exception needs explicit maintainer acceptance. Projection maintenance
  cost and DSQL limits are reported separately.
- Insufficient evidence gives INCONCLUSIVE. Without live DSQL access, local evidence is
  reported separately and the unresolved live gate is named.

Comparisons use A-slice as the baseline, since B, C, C-expr and J are slices too. A
difference counts only when it exceeds the spread of the three repetitions.

## Amendments

None. Every planned cell ran with three repetitions (one for the durability control); nothing
was dropped.
