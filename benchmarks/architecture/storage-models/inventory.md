# Production call sites that depend on where a value is stored

Inventory at `main@b239b7b` of the code whose behaviour depends on whether an
attribute's value lives in an `entity_main` column or in `eav_data`. For each area it
says what the site decides and what candidates B (canonical EAV with projected columns)
and C (JSONB document with projected columns) would do to it. Paths are relative to
the repository root. Line counts are `wc -l` over whole non-test files and overstate
the part that is storage-specific.

Two facts frame everything below.

- **Lists and arrays of objects are already "model B".** `schemameta.ValidateColumnBinding`
  (`internal/schemameta/binding_compat.go:57`) never lets a list bind to a column, so
  every list element and every array-of-objects leaf is authoritative in `eav_data`
  today.
- **The EAV numeric slot holds a float64 image.** `eav_data.value_numeric` is a
  `NUMERIC` column, but the write path stores only a float64 (`storeInEAV`,
  `internal/transform/persistent_record.go`), and `checkBigintImageFit`
  (`internal/transform/bigint_image.go:46`) refuses a bigint outside ±2^53 there. A good
  share of the census and width tooling exists because of this representation, not
  because authority is split.

## 1. Write path (CRUD, batch, transactions)

| Site | Decides today | B | C |
|---|---|---|---|
| `ToPersistentRecord` loop, `internal/transform/persistent_record.go:104` | bound → `storeInMainColumn`, else `storeInEAV` | every value to EAV, bound ones also to the column | every value into the document, bound ones also to the column |
| `buildUpdateMainStatement`, `retainStoredColumns`, `internal/postgres_persistent_repository_main_table.go:104,175` | assigns every populated bound column on each update | assign changed projected columns | same as B, plus the document |
| `replaceEAVAttributesScoped`, `internal/postgres_persistent_repository_eav.go:115` | deletes every known attribute id of the row and reinserts all unbound values | per-attribute delete and insert | removed with `eav_data` |
| `clearedColumns`, `internal/entity_update_unset.go` | unset of a bound attribute sets the column NULL | also deletes the EAV row | also removes the document key |
| `deleteRecordInTx`, `internal/postgres_persistent_repository.go` | deletes main row and all EAV rows | unchanged | one row |
| Batch paths, `internal/postgres_persistent_repository_batch*.go` | same bodies per record | unchanged shape | unchanged shape |
| `txMeter.accept`, `internal/postgres_tx_meter.go:54` | counts `RowsAffected` of every statement against 3,000 | counts rise with attribute count | one main row per entity |

Measured consequence in A: an update of one attribute of an entity with U unbound
values modifies `1 + 2U + 1` rows, whichever attribute changed.

## 2. Read path

| Site | Decides today | B | C |
|---|---|---|---|
| `rowSelectWithAttributes`, `internal/postgres_persistent_repository_single_row.go:40` | one statement: all main columns plus `JSON_AGG` of the row's EAV rows | same statement, more rows aggregated | one row, no join |
| `fromPersistentRecord`, `internal/transform/persistent_record.go:145-167` | reads bound columns, then appends every EAV row; a retained EAV row of a bound attribute overrides the column (#742, #954) | reads EAV only; the column is never read back | reads the document only |
| `readWithEncoding`, `internal/transform/persistent_record_read.go` | decodes per binding encoding (`unix_ms`, `rfc3339`, `bool_smallint`, `bool_text`) | only needed for projection writes | same |

## 3. Query predicates, sort, pagination (PostgreSQL route)

| Site | Decides today | B | C |
|---|---|---|---|
| `hybridMainColumn`, `normalizeHybridPayload`, `internal/sqlgen/predicate_hybrid.go:56,18` | a leaf on a bound attribute becomes `m."<col>" <op> $n`, otherwise an `EXISTS` on `eav_data` | same routing, valid only while the projection is complete | bound: same; unbound: an expression on the document |
| `hasMainTableCondition`, `internal/postgres_condition_helpers.go:16` | anchors the query on `entity_main` if any leaf is bound, else on `SELECT DISTINCT row_id FROM eav_data` | unchanged | always `entity_main` |
| `buildAttributeOrders`, `internal/entity_query_sort.go` | sort key from the column or from a correlated EAV subquery | unchanged | column or document expression |
| `eavIndexDDL`, `cmd/tools/init_db.go` | two generic partial indexes `(schema_id, attr_id, value, row_id)` serve any unbound filter | three, one per typed column | none: an unbound filter scans the schema's documents |
| `optimizedQuerySQLTemplate`, `internal/advanced_query_template.go` | `LIMIT {{.Limit}} OFFSET {{.Offset}}` bound as parameters | unchanged | unchanged |
| Raw-column names in conditions (`IsMainTableColumn`), `ValidateReservedAttrNames` | a condition may name `text_01` directly | still meaningful | still meaningful |

The generic EAV value indexes are the one capability A and B have that C lacks: any
unbound attribute is filterable by index without a declaration. Declared indexes
(`internal/declaredindex`, `internal/schemameta/index_declarations.go:178`) admit only
column-bound attributes in every model.

## 4. Federated hot leg and DuckDB dialect

`internal/postgres_hot_leg.go` projects a sort key from the column or from
`ARRAY_AGG` over `eav_data`; `internal/sqlgen/duckdb_schema_projection.go` maps bound
attributes back into their column slot and unbound ones into a synthetic
`attributes_json`. Parquet holds one column per attribute whatever the binding, so the
warm and cold tiers are already binding-agnostic. B and C would change only the
PostgreSQL-side projection, and C would need a new `attributes_json` source or a
different hot-row shape. This spike did not prototype the hot leg.

## 5. CDC export

`buildSchemaDrivenProjection`, `buildMainEntityQuery`, `buildEAVQuery`
(`internal/cdc/export_sql_builder.go:104,62,76`): bound attributes are read from
`entity_main`, unbound ones from `eav_data` restricted to unbound attribute ids, and
pivoted in DuckDB. Types differ by location: a bound `integer` exports as `INTEGER`,
an unbound one as `DOUBLE`; an unbound `bigint` goes through a `DOUBLE` stage.

- B: read every attribute from `eav_data`; the type split disappears because typed
  columns carry exact values; more rows to scan.
- C: read one row per entity and unnest the document in DuckDB; no pivot.

A schema containing an array of objects is skipped by the export in every model
(`sqlgen.ValidateParquetRepresentable`); that is independent of storage.

## 6. Schema evolution and authority machinery

Exists only because authority is split between two tables:

| Mechanism | Where | B | C |
|---|---|---|---|
| Column slot ownership, no release | `internal/schemaledger/ownership.go` (323), `ownership_report.go` (139) | still needed to keep a reused slot's stale values out of indexes, but no longer protects data | same as B |
| Promotion refusal and lossless backfill (#742) | `internal/schemaledger/rules.go`, apply-schema | becomes a projection backfill with a completeness gate; nothing is deleted | same as B |
| Retained-EAV handling and dual-presence detection (#954, #955) | `fromPersistentRecord`, `widthaudit.TargetsWithRetainedEAV` | not needed: EAV is always current | not needed: no EAV |
| Demotion needing a data copy (#730 class) | no copy step exists today | metadata change plus clearing the column | same as B |
| Unique-key `StorageHash` rebuild on a storage move | `internal/uniquekey/ddl.go:142` | not needed: keys read the authority | same |
| Bound-column width audits | `internal/widthaudit/column_census.go` | become projection checks | same |

Needed in any model: the generation ledger and gate (`internal/schemaledger` entry,
store, tracker, gate, plan), the D2 type-change rules, `baseline-schema` and
`apply-schema` orchestration.

Driven by the EAV value representation rather than by the split: the EAV
integer-width census, the EAV date-image check, the scalar-under-list census
(`cmd/tools/census_scalar_shapes*.go`). B keeps them unless it also adopts typed
columns, which is what this spike's B does; C removes them together with `eav_data`
and needs an equivalent check that a document matches its schema.

## 7. Unique keys, claims, conditional writes

- Unique keys work on bound and unbound attributes alike
  (`internal/schemameta/unique_key_declarations.go`); values live in a separate key
  table. Unaffected by B and C apart from where the value is read.
- Claim groups require bound columns (`planClaimGroup`, `claimGroupKeyColumns`,
  `internal/entity_tx_claim_group.go:20,67`): the head predicate is a correlated
  self-join on `entity_main` served by a declared index. Unaffected as long as the
  projection is complete; under B and C it becomes one more reader that must respect
  the projection's state.
- Conditional writes and `mutate_where` render through the same anchor choice as
  queries.

## 8. Approximate size of each area

| Area | Non-test lines | Share that is split-specific |
|---|---|---|
| OLTP predicates, sort, read | ~4,250 | routing and the EAV anchor |
| Declared indexes | ~810 | none: bound-only in every model |
| Hot leg and DuckDB projection | ~2,890 | the column-slot mapping |
| CDC export | ~1,250 | the two-source projection and type split |
| Schema evolution tooling | ~3,720 split- or representation-driven, ~2,500 model-agnostic | see section 6 |
| Value transform | ~2,130 | binding dispatch and fit checks |
| Keys, claims, conditional writes | ~2,390 | claim-group column requirement, `StorageHash`, cleared columns |
| DSQL row accounting and write path | ~1,400 | the delete-and-reinsert EAV replace |

Not verified in this inventory: whether a registration path refuses binding a scalar
that sits inside an array of objects, and whether demotion is meant to copy column
values (`rules.go` allows the change and no copy step was found).
