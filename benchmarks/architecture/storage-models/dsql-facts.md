# Aurora DSQL facts used by this spike

This spike has no access to a live Aurora DSQL cluster. Every DSQL statement in the
report is one of:

- `[Docs]`: quoted from the AWS Aurora DSQL User Guide, pages retrieved 2026-12-09.
- `[Model]`: computed from rows and bytes measured on PostgreSQL, combined with a
  `[Docs]` limit.

Neither is evidence of what a cluster does. MiniStack's strict proxy runs PostgreSQL
behind a SQL validator and was not used to infer DSQL behaviour either. The last section
lists what only a real cluster can settle; those are the open live gates for #817.

Pages are under `https://docs.aws.amazon.com/aurora-dsql/latest/userguide/`.

## Storage types and JSONB `[Docs]`

From `working-with-postgresql-compatibility-supported-data-types.html`:

- `json` and `jsonb` are in the table of supported column types ("JSON data", "Binary
  JSON data"), each with a limit of 1 MiB and index support "No". They are not in the
  "Query runtime data types" section, which names only the array type.
- "Aurora DSQL automatically applies compression to large `json` and `jsonb` values
  during `INSERT` and `UPDATE` operations. The 1 MiB limit applies to the compressed
  size".
- "Aurora DSQL supports all PostgreSQL JSON functions and operators from section 9.16
  JSON Functions and Operators with identical behavior."
- Arrays are runtime-only: "The following data types are supported only during query
  runtime: Array type". A `text[]` or `jsonb[]` column is therefore not available.
- `numeric`: "The maximum precision is 1000 and scale can be between -1000 and 1000",
  and "The default is `numeric (18,6)`" when no size is given. An unqualified
  `eav_data.value_numeric NUMERIC` gets 12 integer digits on DSQL, one short of a
  present-day epoch-millisecond value.
- "Values in primary key columns and in the key columns of a secondary index are always
  stored uncompressed."

## Indexes `[Docs]`

From `create-index-syntax-support.html`:

- Syntax: `CREATE [ UNIQUE ] INDEX ASYNC [ [ IF NOT EXISTS ] name ] ON table_name
  ( { column_name | ( expression ) } [ NULLS { FIRST | LAST } ] [, ...] )
  [ INCLUDE ( column_name [, ...] ) ] ... [ WHERE predicate ]`. There is no `USING`
  clause, so no access method can be chosen. GIN is not mentioned on any page read.
- "An index field can be an expression computed from the values of one or more columns
  of the table." "All functions and operators used in an index definition must be
  immutable."
- "The optional `WHERE` clause defines a partial index."
- Index creation "is always asynchronous, so you must specify the `ASYNC` keyword."

From `create-table-syntax-support.html`: the column constraint
`GENERATED ALWAYS AS ( generation_expr ) STORED` is in the supported syntax. The page
gives no restrictions on the expression.

## Limits `[Docs]`

From `CHAP_quotas.html` (none configurable) and the migration page
`working-with-postgresql-compatibility-unsupported-features.html`:

| Limit | Value |
|---|---|
| Rows mutated in a transaction | 3,000 |
| Data modified in a write transaction | 10 MiB |
| Row size | 2 MiB |
| Column not part of an index | 1 MiB |
| Combined size of primary-key columns | 1 KiB |
| Combined size of secondary-index columns | 1 KiB |
| Columns in a primary key or secondary index | 8 |
| Indexes per table | 24 |
| Columns per table | 255 |
| Query memory | 128 MiB per transaction |
| Transaction duration | 5 minutes |
| Connection duration | 60 minutes |

"A transaction can modify up to 3,000 rows, regardless of the number of secondary
indexes." The row budget therefore counts table rows, not index entries. The byte
budget is where index width could matter; the pages do not say how index entries are
charged against the 10 MiB.

## Transactions `[Docs]`

- "The transaction isolation level is fixed at PostgreSQL Repeatable Read."
- Conflicts are evaluated at commit: "When Aurora DSQL detects a conflict, it returns a
  PostgreSQL serialization failure with SQLSTATE code 40001", with `OC000` for a data
  conflict and `OC001` for a schema conflict.
- "DDL and DML operations require separate transactions"; "A transaction can include
  only 1 DDL statement".
- "The database uses the C collation only."
- Triggers: the migration page says "For trigger-like functionality, implement
  event-driven logic in your application layer." A projection cannot be maintained by a
  trigger; it is application SQL in the write transaction.

## What this means for the candidates

- Candidate C's authoritative `jsonb` column is documented as storable. `[Docs]`
- An index on a JSONB expression such as `((doc->>'status'))` is not documented either
  way. The `jsonb` type has index support "No", which the page states about the column
  type; the index page allows expressions over immutable operators, and `->>` is
  immutable in PostgreSQL. These two statements do not decide the case. The spike
  therefore treats application-maintained typed columns as the portable projection for
  C, and measures native expression indexes as a PostgreSQL-only variant.
- A whole entity in C is one table row, where A and B spend one `eav_data` row per
  unbound or canonical attribute value. Under a 3,000-row budget this is the largest
  modelled difference between the candidates. `[Model]`
- A C document is bounded by 1 MiB compressed per value and 2 MiB per row. A and B have
  no per-entity bound of this kind, only per-row and per-transaction ones. `[Docs]`

## Open live gates (need a real cluster, #817)

1. Does `CREATE INDEX ASYNC ... ((doc->>'k'))` succeed on a `jsonb` column, and does the
   planner use it for equality, range and `ORDER BY`?
2. Does `GENERATED ALWAYS AS ((doc->>'k')::bigint) STORED` succeed, and can the
   generated column be an index key?
3. How is a `jsonb` update charged against the 10 MiB transaction budget: the whole new
   value, or the delta? How are index entries charged?
4. Does rewriting a large `jsonb` value on every partial update raise the cost of an
   `OC000` retry, or its rate? Every candidate writes the entity's `entity_main` row on
   every update, so two concurrent writers to one entity conflict in all of them; what
   differs is the work a retry repeats.
5. The PostgreSQL version a cluster reports and the exact SQLSTATE and timing (statement
   or `COMMIT`) of row- and byte-limit rejections. #824 owns the limit measurement.
6. Read latency of `jsonb` point lookups and of documents near the 1 MiB bound, and the
   compression ratio DSQL achieves on Forma-shaped documents.
