# Aurora DSQL budget analysis

Every figure here is `[Model]`: rows and bytes measured on local PostgreSQL 16, set
against limits quoted from AWS documentation in `dsql-facts.md`. No statement was run on
a DSQL cluster. Where a conclusion needs one, it says so and is INCONCLUSIVE.

## Rows per transaction

DSQL allows 3,000 modified rows per transaction, "regardless of the number of secondary
indexes". Forma enforces the same number itself by summing the affected-row count of
every statement (`internal/postgres_tx_meter.go`), so a delete followed by a reinsert of
the same key counts twice. The table uses that counting. Rows per entity are the medians
measured at 100k entities, 8 bound attributes, density 0.5 (`matrix.md`), and include the
`change_log` row and, on create and delete, the unique-key row.

| Operation | Attributes | A hybrid | B canonical EAV | C document + columns |
|---|---|---|---|---|
| create | 20 / 50 / 100 | 12 / 27 / 52 | 20 / 35 / 60 | 3 / 3 / 3 |
| update 1 attribute | 20 / 50 / 100 | 20 / 50 / 99 | 4 / 4 / 4 | 2 / 2 / 2 |
| update 5 attributes | 20 / 50 / 100 | 20 / 51 / 100 | 11.5 / 11.5 / 11.5 | 2 / 2 / 2 |
| update 20 attributes | 20 / 50 / 100 | 23 / 55 / 105 | 31 / 37 / 37 | 2 / 2 / 2 |
| delete | 20 / 50 / 100 | 12 / 27 / 52 | 20 / 35 / 60 | 3 / 3 / 3 |

Largest atomic batch that fits in 3,000 rows:

| Operation | Attributes | A hybrid | B canonical EAV | C document + columns |
|---|---|---|---|---|
| create | 20 / 50 / 100 | 250 / 111 / 57 | 150 / 85 / 49 | 1,000 |
| update 1 attribute | 20 / 50 / 100 | 150 / 60 / 30 | 750 | 1,500 |
| update 5 attributes | 20 / 50 / 100 | 147 / 59 / 29 | 260 | 1,500 |
| update 20 attributes | 20 / 50 / 100 | 130 / 54 / 28 | 96 / 81 / 81 | 1,500 |

Reading the table:

- A's update cost follows the entity's width, not the size of the change, because the
  write path deletes and reinserts every unbound value. That is a property of the
  current write path and not of hybrid storage: a per-attribute update in A would give
  about `2 + 2c` rows for `c` changed unbound attributes, the same as B. This was not
  measured.
- B is the most expensive model for create and delete, since bound values are stored
  twice, and the cheapest EAV model for small updates.
- C's row count does not depend on the entity at all. Its limit is bytes.

Whether DSQL itself counts a delete and reinsert of one key as one mutation or two is
not documented. If it counts one, A's real DSQL ceiling for updates is about twice the
figure above while Forma's own meter still refuses at the lower number.

## Bytes per transaction, row and value

Limits: 10 MiB per transaction, 2 MiB per row, 1 MiB per column value. The measured
proxy is WAL bytes per operation with full-page images off, which includes index entries
and record headers. DSQL's own accounting is not documented.

| Operation | Attributes | A hybrid | B canonical EAV | C document + columns |
|---|---|---|---|---|
| create | 20 / 50 / 100 | 4.7 / 8.9 / 15.9 KB | 7.2 / 11.4 / 18.4 KB | 2.5 / 2.9 / 3.6 KB |
| update 1 attribute | 20 / 50 / 100 | 4.2 / 8.9 / 17.1 KB | 1.6 / 1.6 / 1.6 KB | 2.1 / 2.5 / 3.1 KB |

- For entities of this size, rows bind before bytes in every model: C's 1,000-entity
  create batch is about 3.6 MB by this proxy.
- C writes the whole document on every update, so its bytes per update grow with the
  entity and B's do not. At 100 attributes C already writes twice B's bytes for a
  one-attribute change. A document of `S` bytes caps an atomic batch near
  `10 MiB / S`: about 100 entities at 100 KiB and 10 at 1 MiB, far below the row
  limit. Whether DSQL charges the whole new value is open live gate 3.
- C has a hard entity size bound that A and B lack: 1 MiB per document value.
  The harness's largest entity is about 2 KiB, so nothing here approaches it. An
  entity with a long list or a large array of objects would. A and B spread such an
  entity over many rows and are bounded only by the row and byte limits per
  transaction.

## Indexes

DSQL allows 24 indexes per table, 8 key columns and a 1 KiB key. `entity_main` carries
10 default indexes today, leaving 14 for declared ones, in A, B and C alike. B adds one
index to `eav_data` (3 where A has 2). C removes `eav_data` and its indexes and adds
none.

C-expr would spend one index per filterable attribute from the same 24 and has no
generic index for undeclared attributes. Whether an expression over a `jsonb` value can
be an index key on DSQL at all is open live gate 1; until it is answered C-expr is
PostgreSQL-only.

## Concurrency

DSQL runs at repeatable read with optimistic conflict detection and reports conflicts as
SQLSTATE 40001. Every candidate updates the entity's `entity_main` row on every write,
so two concurrent writers to one entity conflict in all of them, and the abort rate for
a given workload should be the same. What differs is the work an aborted attempt
repeats, which follows the row and byte figures above. The local harness serialises
writers with an advisory lock and cannot observe an abort, so retry rate and retry cost
on DSQL are INCONCLUSIVE.

## What a live cluster has to settle

The six gates in `dsql-facts.md`. Gates 1 to 3 decide C: whether `jsonb` expressions can
be indexed (C-expr), and how a document rewrite is charged. None of them affects A or B,
which use only types and index forms Forma already runs on DSQL.
