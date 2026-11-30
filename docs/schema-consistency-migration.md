# Schema Consistency Migration Guide

This guide covers the upgrade to the schema/metadata consistency hardening introduced in PR `#121` (`709c31a`).

## What Changed

Older releases tolerated several schema and metadata inconsistencies by logging warnings or silently skipping bad records. The hardened release turns those cases into startup or request-time errors.

The checks `#121` introduced fail on:

- duplicate `schema_id` values in the schema registry table
- duplicate `attributeID` values inside a single `<schema>_attributes.json`
- duplicate hot-column bindings inside a single `<schema>_attributes.json`
- EAV rows whose `attr_id` is not present in metadata for that schema — **since
  superseded, see below**
- EAV rows whose value is stored in the wrong physical column (`value_text` vs `value_numeric`)
- writes that reference attributes not defined in schema metadata

**Superseded since `#294`.** The runtime path no longer errors on EAV rows whose
`attr_id` is absent from metadata: it skips them on read and preserves them on
write. Since `#341` the validator likewise reports the ones a `retired` ledger
entry accounts for as informational rather than as failures. Only that one
bullet changed; the rest of the list still fails as written. See
[Unknown attribute IDs in EAV](#unknown-attribute-ids-in-eav).

A later release (`#314`) adds one more startup check and one more request-time check:

- any schema registered in `schema_registry` whose `<schema>.json` cannot be loaded and resolved fails **server startup**
- create payloads that violate their entity's JSON Schema are rejected with `400`

A later release (`#342`) adds one more startup check:

- any active attribute that rebinds a **retired** attributeID, main-column
  binding, or folded parquet column fails **server startup**

A later release (`#741`) adds one more startup check, and one more
`apply-schema` refusal:

- a schema whose ledger shows an attribute sharing a main column with another
  (both recorded on it, at the same time or one after the other) fails
  startup of the server, the Lambda entrypoint, `cdc-flush` and `cdc-init`
  until every such attribute is retired
- `apply-schema` refuses to bind an attribute to a main column the schema's
  generation ledger has recorded for a different attribute

All of these are covered below.

## Retired attach hot leg (`#858`)

Federated queries now read the hot tier only over pgx. Before upgrading:

- Remove `hotLegTransport: "attach"` from configuration, or set it to `"pgx"`.
  For `cmd/server`, unset `DUCKDB_HOT_LEG_TRANSPORT=attach` or set it to `pgx`.
  An empty transport also means pgx. Both config-based factory constructors
  reject the retired value before any I/O, even without a preceding
  `Config.Validate` call.
- Go embedders must remove references to the deleted public
  `forma.HotLegTransportAttach` constant and `forma.HotLegTransport.IsPgx()`
  method. Set `forma.HotLegTransportPgx` (or leave the field empty), and remove
  transport-selection branches: there is no alternate transport. If validating
  settings separately from factory construction, use `DuckDBConfig.ValidateHotLeg`
  rather than testing whether the field equals `"pgx"`; empty is valid too.
- Size the PostgreSQL pool above `duckdb.maxConnections`: a federated pass holds
  one pooled connection through the parquet read. Clear the stored-image census
  in the [deployment checklist](#deployment-checklist) before upgrading; the hot
  leg uses the OLTP reader, and there is no attach rollback for rows it refuses.

## Recommended Migration Flow

1. Stop writes to the target environment.
2. Back up the database.
3. Run the checked-in SQL script for DB-level sanity checks.
4. Run the checked-in Go validator for full metadata-aware validation.
5. Fix all reported issues — never by deleting EAV rows the validator reports in
   the informational block. Those are `#294`-preserved rows; deleting them is
   irreversible. See
   [Unknown attribute IDs in EAV](#unknown-attribute-ids-in-eav).
6. Deploy the hardened release.
7. Run the validator again after deploy.

For development and staging, a 5-15 minute maintenance window is usually enough.

## Quick Commands

DB-level SQL check:

```bash
psql "$DATABASE_URL" \
  -v schema_table=schema_registry_dev \
  -v eav_table=eav_data_dev \
  -v entity_main_table=entity_main_dev \
  -f scripts/validate_schema_consistency.sql
```

Full validation:

```bash
make validate-schema-consistency \
  DB_HOST=localhost \
  DB_PORT=5432 \
  DB_USER=postgres \
  DB_PASSWORD=postgres \
  DB_NAME=forma \
  DB_SSL_MODE=disable \
  SCHEMA_TABLE=schema_registry_dev \
  SCHEMA_DIR=cmd/server/schemas \
  EAV_TABLE=eav_data_dev \
  CHANGE_LOG_TABLE=change_log_dev \
  ENTITY_MAIN_TABLE=entity_main_dev \
  WIDTH_EXPORT_CUTOVER=2026-08-29T00:00:00Z
```

`WIDTH_EXPORT_CUTOVER` is optional; see
[EAV integer values past their declared width](#eav-integer-values-past-their-declared-width-501).

Direct tool invocation:

```bash
./build/tools validate-schema-consistency \
  --db-host localhost \
  --db-port 5432 \
  --db-user postgres \
  --db-password postgres \
  --db-name forma \
  --db-ssl-mode disable \
  --schema-registry-table schema_registry_dev \
  --schema-dir cmd/server/schemas \
  --eav-table eav_data_dev \
  --change-log-table change_log_dev \
  --entity-main-table entity_main_dev \
  --width-export-cutover 2026-08-29T00:00:00Z
```

Repair what the integer-width census reports by rewriting each attribute
through the API; see
[EAV integer values past their declared width](#eav-integer-values-past-their-declared-width-501).

## What Each Checker Covers

### SQL Script

`scripts/validate_schema_consistency.sql` is useful when you want a fast database-only pass in `psql`.

It checks:

- duplicate `schema_id` values in the schema registry table
- duplicate `schema_name` rows in the schema registry table
- `eav_data.schema_id` values that do not exist in the registry
- `entity_main.ltbase_schema_id` values that do not exist in the registry
- rows with both `value_text` and `value_numeric` populated
- rows with neither `value_text` nor `value_numeric` populated
- duplicate logical primary keys in `entity_main`
- duplicate logical primary keys in `eav_data`

### Go Validator

The Go validator reuses the same metadata loading path the server uses at runtime. That means it will catch the same startup failures before you deploy.

It validates:

- schema registry rows can be loaded without duplicate schema IDs
- every referenced `<schema>_attributes.json` parses successfully
- each schema’s metadata has unique `attributeID` values
- each schema’s metadata has unique `column_binding.col_name` values
- every active `column_binding.col_name` is a column `entity_main` has
  (`#557`) — `foo`, `text_99` or `TEXT_01` are refused; the server refuses to
  start on the same shapes, so run this before deploying a build carrying the
  guard
- every active `column_binding` can round-trip its `valueType` through the
  bound column and encoding (`#459`) — e.g. `text`→`uuid_02` or `bool` with
  the default encoding are refused; the server refuses to start on the same
  shapes, so run this before deploying a build carrying the guard
- no active `smallint` or `integer` attribute is bound to
  `ltbase_created_at`, `ltbase_updated_at` or `ltbase_deleted_at` (`#745`);
  the server refuses to start on the same shape, so run this before deploying
  a build carrying the guard
- `eav_data.attr_id` values all map to known metadata IDs for the same
  `schema_id` — ids belonging to a `retired` ledger entry (`#342`) are reported
  as informational rather than as failures, because those rows are the `#294`
  preserved state (`#341`)
- numeric/date/bool values are not incorrectly stored in `value_text`
- text/uuid/list values are not incorrectly stored in `value_numeric`
- no `list` attribute still carries a scalar row (`array_indices = ''` with a
  value), left over from before the attribute became a list (`#372`)
- no unbound `date`/`datetime` attribute (or list of them) carries an
  `eav_data.value_numeric` image the upgraded read path refuses: a number
  that is not whole (a fraction, `NaN`, `±Infinity`) or one past 2^53 epoch
  milliseconds (`#592`). After the upgrade such a row, and every update of it
  that does not name the attribute, is a consistency error
- no EAV-only `smallint`/`integer`/`bigint` value (list items included) lies
  outside its declared width or is non-integral in a way that makes the tiers
  disagree (`#501`). It reads `--change-log-table` to tell exported rows from
  pending ones; pass `--change-log-table ''` on a deployment without CDC
  (or set `CHANGE_LOG_TABLE=` explicitly empty: the tool and the
  `make validate-schema-consistency` target keep an empty value instead of
  falling back to `change_log_dev`)
- no `bigint` bound to a `double_*` column holds a value outside ±2^53 or one
  that is not a whole number (`#618`). The census reads these columns from
  `--entity-main-table`, and fails when a schema declares such a binding and
  the table name is empty
- every image of a `date`/`datetime` bound with the `rfc3339` encoding is the
  canonical image of its instant (`#842`, `rfc3339.Judge`), read from
  `--entity-main-table`. An image the read refuses fails as
  `rfc3339 images the OLTP read refuses`, the canonical shape naming no day
  (`2024-02-30T03:04:05.250Z`) included. An image the read parses that is
  not canonical (an offset, a fraction of other than three digits, a
  whole-second image `migrate-rfc3339` has not rewritten, a sub-millisecond
  fraction) fails as `rfc3339 images that are not canonical`, with its repair
  kind, because the PostgreSQL route and the DuckDB tiers can answer
  differently on its row (`docs/rfc3339-storage-contract.md`)
- every `bool` bound with the `bool_text` encoding holds `"1"`, `"0"` or
  NULL in `--entity-main-table` (`#404`, `#857`). Any other image fails as
  `bool_text images the OLTP read refuses`; see
  [bool_text images the read refuses](#bool_text-images-the-read-refuses-404-857)
- no column-bound attribute keeps an `eav_data` record its main column does
  not hold (`#742`). Every route reads a bound attribute from its column
  alone, so such a record is a value no route answers; see
  [Records kept from before an EAV-to-bound promotion](#records-kept-from-before-an-eav-to-bound-promotion-742).
  A record its column already holds is reported as informational

Use both checks before upgrading. The SQL script gives quick database facts; the Go validator gives the final runtime-compatible answer.

## Interpreting Failures

### Duplicate schema IDs

Example validator failure:

```text
validate-schema-consistency: load schema metadata: failed to load schema registry: duplicate schema id 100 for contact and lead
```

Fix by assigning one schema a new unused ID and updating the corresponding `schema_id` foreign keys in:

- `eav_data_*`
- `entity_main_*`
- `change_log_*`

### Duplicate attribute IDs in metadata

Example startup failure:

```text
schema contact has duplicate attribute id 7 for email and phone
```

Fix the conflicting `<schema>_attributes.json` file and re-run the validator.

### Duplicate column bindings

Example startup failure:

```text
schema contact has duplicate column binding text_01 for email and phone
```

Only one attribute may own a given hot column inside a schema. Remove or change one binding.

### Unknown attribute IDs in EAV

Example validator output:

```text
- unknown attribute IDs in eav_data_dev: schema_id=100 attr_id=99 rows=12
```

That means the table contains rows that current metadata cannot decode. **Three**
different things can put an `attr_id` in this state, and they call for opposite
actions: the rows were **never legitimate** (case (i)), they are **preserved by
attribute removal** (`#294`, case (ii)), or the attribute is still legitimate and
its **metadata was lost by accident** (case (iii)). Since `#341` the validator
classifies case (ii) for you whenever the ledger carries the retired entry, so
the manual determination below is only needed for what the validator still
reports as a **failure**.

Concretely: rows whose `attr_id` matches a `retired` ledger entry are reported in
a separate informational block and do not fail the run.

```text
schema consistency checks passed for 3 schema(s), 1 informational finding(s)
informational (not a failure):
- preserved EAV rows for retired attributes in eav_data_dev: schema=visit schema_id=1 attr_id=25 attribute=contactSnapshot rows=12
```

Everything else still comes out as an `unknown attribute IDs` **failure**, and
that is what the rest of this section is for.

**Determine which case you are in before touching any row.** Version control on
the schema files is the record: check whether that `attr_id` was ever a
legitimate attribute in an earlier generation of the schema's
`<schema>_attributes.json`, whether it was later removed, and whether the entry
that should describe it is simply missing. The determination is yours whenever
the validator reports a **failure** rather than an informational finding, and
three possibilities remain at that point: the rows were never legitimate (case
(i)), the attribute was retired **before** `#342` so no `retired` entry records
it and the validator can only see an unledgered id (case (ii), *unledgered
variant* — the ledgered majority of case (ii) never reaches you as a failure at
all), or legitimate metadata was lost by accident and must be restored
(case (iii)).

**Case (i) — never legitimate.** The rows came from a bad deployment, a
mis-mapped import, or leftover test data: no schema generation ever defined that
`attr_id`, and no metadata is missing. Fix by deleting the orphaned EAV rows.

**Case (ii) — preserved by attribute removal (`#294`).** The attribute did exist and was removed from the schema. Since `#294` (tolerate-and-preserve) these rows are the **expected** state: the read path skips them and the write path preserves them untouched, so removing an attribute is non-destructive and re-adding it (same `attributeID`) restores the stored values. **Do not delete them.** Deletion is destructive and irreversible — it permanently forfeits the re-add restore path — and nothing else in the system is asking you to do it. Leave the rows in place and treat the validator finding as informational.

This case reaches you as a *failure* only when the attribute was removed before
`#342`, so the ledger carries no `retired` entry to classify it against. The
repair is to rebuild that entry, not to delete the rows — see
[Removing an attribute](#removing-an-attribute-342).

**Case (iii) — metadata lost by accident.** The attribute is still legitimate and
genuinely belongs to the schema, but its metadata is gone — a partial deploy, a
rollback that reverted the attributes file but not the data, or a ledger entry
hand-deleted before `#342`. The fix is to **restore the metadata, not to touch
the rows**: put the property back into `<schema>.json` and re-run
`generate-attributes` (or restore the attributes file from version history),
keeping the original `attributeID`. Once metadata describes the id again the
rows decode as they always did. If the attribute is not wanted back, retire it
properly instead — see
[Removing an attribute](#removing-an-attribute-342).

If you cannot establish which case applies, treat the rows as case (ii) and leave them alone; keeping undecodable rows costs storage, deleting recoverable ones costs the data.

Whichever case applies, an `attributeID` freed by removing an attribute must never be reused for a different attribute: the preserved rows would silently bind to the new attribute's name, or make the row unreadable with a storage type mismatch. Since `#342` that is enforced at startup rather than left to convention — see [Removing an attribute](#removing-an-attribute-342) below.

### Removing an attribute (`#342`)

**The blessed workflow is: delete the property from `<schema>.json`, then run
`generate-attributes`. Never hand-delete an entry from
`<schema>_attributes.json`.** The attributes file is the schema's attributeID
ledger, not just its list of active attributes. The generator keeps the dropped
attribute's entry, marks it `"retired": true`, and forces its required policy to
optional — so the `attributeID`, any `column_binding`, and the attribute's
folded parquet column all stay reserved against the EAV rows `#294` preserved.

Retired entries are ledger-only. Every metadata registration path validates the
**full** file — retired entries included — and strips them only afterwards, so a
retired attribute reads, writes, flushes, and projects exactly as if its entry
were absent.

The `retired` marker is **generator-owned**: it records that
`generate-attributes` no longer produces the entry. Hand-setting it on an
attribute the schema still declares is not a supported way to hide a live
attribute — the next `generate-attributes` run finds the property, sees the
type is unchanged, and silently clears the marker again. To retire an
attribute, remove it from `<schema>.json` and regenerate.

**Startup guard.** Handing a retired `attributeID` to a different attribute
aborts startup:

```text
schema contact reuses attribute id 7: retired attribute phone (valueType text) still owns preserved EAV rows and cannot be rebound to mobile; re-add the original name and valueType to restore it, or assign a new id
```

The main-column analogue fires when an active attribute claims a retired
attribute's hot column:

```text
schema contact reuses main column text_01: retired attribute phone (valueType text) still owns its stored values and cannot share the column with mobile; keep the binding retired or assign a new column
```

A folded-parquet-column collision with a retired attribute is rejected the same
way: already-flushed parquet files still carry that column. In every case the
fix is to give the **new** attribute an unused id/column — never to delete the
retired entry.

**Re-adding.** Putting the property back into `<schema>.json` under the same
name, the same `valueType` **and** the same `items_type`, then re-running
`generate-attributes`, clears the `retired` marker; the preserved EAV rows
become visible again — **but only for rows that have not yet been flushed to
the lakehouse.** The CDC export builds its `attr_id IN (...)` filter from the
*active* attribute cache, which no longer contains the retired entry
(`internal/cdc/export_sql_builder.go`), so a retired attribute's values are
never written to delta or base parquet. Once a row has flushed
(`change_log.flushed_at != 0`) it is served from the warm/cold tier, where that
column simply does not exist, and the preserved Postgres EAV row is unreachable
by federated reads. **On a CDC-enabled (lakehouse) deployment, treat retirement
as effectively irreversible for already-flushed rows**; un-retiring restores
values only for rows still resident in the hot tier.

The asymmetry cuts the other way too. Because the Postgres EAV row survives, an
unrelated later update makes that row hot again, and the *next* flush exports
the re-added attribute — resurrecting per row a value that read `NULL` while
the attribute was retired. Plan a retirement on the assumption that the value
disappears from reads immediately and may reappear row-by-row on subsequent
writes. This is inherited `#294` tolerate-and-preserve behavior, not something
`#342` introduced; `#342` only makes the retirement explicit in the ledger.

Re-adding under a different `valueType` or `items_type` is
a generator error naming the attribute and both the old and the new
type/items — the stored rows carry the old physical type and would be
unreadable. Renaming an attribute is *not* a re-add: it needs a fresh
`attributeID`, and the old entry stays retired.

The same type rule covers *live* attributes since `#732`.
`generate-attributes` keeps an existing entry's `valueType` and `items_type`
when the JSON Schema still maps to the same family, so a hand-set `bigint`,
`integer`, `smallint`, `uuid` or `datetime` survives regeneration. It refuses
a family change (a number becoming a string, `format: date` added to a `text`
string, a scalar becoming an array) and leaves the attributes file untouched.
That includes an array of the scalar's own family: a pre-`#204` ledger
recorded a primitive array as its element type, and the file cannot show
whether such an entry is that or a live scalar whose rows are still scalar
rows (see the `#372` section below). If the property was always an array,
record `valueType: list` with the old type as `items_type` by hand; the
generator keeps it from then on.
Treat a live type change as a remove-then-add-under-a-new-name, not an edit.
The refusal protects only this tool: an attributes file edited by hand is
loaded as written. The policy for type changes is fail-closed (`#710`); see
[Schema Evolution and Declared Types](./schema-evolution.md#d2-schema-type-evolution-fails-closed-710)
for what is and is not enforced.

**Shipped schemas already carrying the marker.** Two entries are now
`retired: true`, for different reasons — in both cases because
`generate-attributes` no longer *produces* the entry, which is what the marker
records:

- `visit_full_attributes.json` `logs` (`attributeID` 29) — the `logs` property
  was removed from `visit_full.json`. This is the ordinary removal case, and it
  is the **breaking** one of the two.
- `visit_attributes.json` `contactSnapshot` (`attributeID` 25) — the
  `contactSnapshot` property is still declared in `visit.json`, but as a `$ref`
  to `lead.json#/properties/contact`, which is an **object**. The generator now
  resolves that `$ref` and traverses into it, emitting one entry per leaf
  (`contactSnapshot.annualIncome`, `contactSnapshot.birthday`, …) and no bare
  `contactSnapshot` entry. The `attributeID` 25 entry is a leftover from when
  `$ref`s were not followed and the node was recorded as a single `text` value.

In both cases the EAV rows under those ids flip from visible to skipped-on-read,
and the rows themselves are preserved (`#294`). **The operational impact of the
two is not symmetric**, so assess them separately:

- **`logs` (29) is write-breaking, not merely read-affecting.**
  `visit_full.json` declares no `logs` property *and* sets no
  `additionalProperties`, so JSON Schema validation lets the extra key through:
  before this change **both** payload shapes reached `attributeID` 29. `logs`
  was declared an *array of strings* until it was removed, and the transformer
  recurses into an array under the *bare* attribute name — one EAV row per
  element, distinguished only by `array_indices` — while a scalar payload lands
  on the same name with empty `array_indices`. Either shape resolved through the
  attribute cache, so id 29 was written and read back. After this change the
  attribute is stripped from the active cache, so a write carrying `logs` in any
  shape is rejected with `400 attribute 'logs' is not defined for this schema`,
  and any values already stored under id 29 disappear from reads. If any client
  was writing `logs` to `visit_full`, this is a breaking API change for that
  client, and — unlike an ordinary retirement — **`attributeID` 29 cannot be
  restored under its original shape**:
  - Re-adding the original array declaration makes `generate-attributes` emit
    `valueType: list` / `items_type: text` (the shape `attendees` carries in the
    same ledger). Entry 29 is recorded `valueType: text`, so the retired-re-add
    type check refuses it and tells the operator to "restore the original type
    or use a new attribute name" — a demand the original type cannot satisfy.
  - Re-adding it as a scalar `text` property does pass that check and un-retires
    29, but it does not repair the break: since `#314`, JSON Schema validation
    rejects the array payload a legacy client sends, and the preserved rows
    carry `array_indices`, so reads materialize an array under a property the
    schema now declares a string.

  So there are two honest paths, and neither restores id 29 to service:
  - Accept the break: update clients to stop sending `logs`. Values under id 29
    stay preserved on disk but unreadable.
  - Declare a **new** property under a different name as an array of strings.
    `generate-attributes` treats an unseen name as new, assigns it a fresh
    `attributeID` above the current maximum with `valueType: list` /
    `items_type: text`, and leaves entry 29 retired with its rows untouched. The
    old values do not migrate themselves — copy them across if they matter.
- **`contactSnapshot` (25) is practically inert.** Reaching the bare
  `attributeID` 25 leaf requires the client to send `contactSnapshot` as a
  *scalar*: an object payload recurses through the map branch of the
  transformer's flattening and lands on `contactSnapshot.<leaf>` entries, never
  on the bare name. Neither shape reaches the writer today.
  `contactSnapshot` carries `x-relation`, and
  `RelationIndex.StripComputedFields` has always removed the bare root from the
  payload whatever the type of its value, so a scalar has not been written since
  the strip existed; `#318` extended the strip to the dotted descendants too.
  Both are removed before validation and before persistence, and silently rather
  than as a rejection (see `docs/error-handling.md`, "Relation subtrees are
  never caller-writable"). So rows under id 25 can only exist if some client
  wrote a scalar before that, and no supported write path can produce new ones.
  `contactSnapshot` also has no property to re-add — it would un-retire only if
  that node ever resolved to a scalar again, which is not an operator action;
  treat `attributeID` 25 as permanently reserved.

**Residual gap.** The startup guard reads only `<schema>_attributes.json`, so
an entry hand-deleted from that file is invisible to it. The generation ledger
(`#733`) does not depend on the file, and it closes the gap for every removal
made after the schema's baseline: each generation carries a removed
attribute's entry as retired whether or not the file still holds it. So
`apply-schema` refuses to declare its `attributeID` under another name, and
since `#741` refuses to bind another attribute to its main column; see
[Main-column ownership in the generation ledger](#main-column-ownership-in-the-generation-ledger-741).

A removal from before the baseline still leaves no record anywhere: not in the
file, because the entry was deleted, and not in the ledger, because
`baseline-schema` recorded the file as it then was. For those attributes the
never-reuse rule is still documentation-only: check the schema files' version
history before assigning any `attributeID` or main column that no current
entry claims. The folded parquet column of a hand-deleted entry is in the same
position whenever it was removed: that collision is checked only against the
entries the file holds. The one exception is an attribute that shared a main
column (`#741`): the ledger keeps its name from being taken, and the
data-plane gate refuses an active attribute already recorded under it.

**Rebuilding a lost ledger entry.** Hand-add the entry back to
`<schema>_attributes.json` under its original name, with its original
`attributeID`, its original `valueType` (and `items_type`, for a list), **and its
original `column_binding.col_name` if the attribute had a hot column**, marked
retired:

```json
"legacy_field": {
  "attributeID": 9,
  "valueType": "text",
  "column_binding": {"col_name":"text_01"},
  "retired": true
}
```

The `column_binding` matters as much as the id, and like `valueType` it has to be
recovered from the schema files' version history — nothing derives it. Omit it
and the entry reserves only the id: a later attribute can bind that main-table
column with the guard silent, and reads then serve the retired attribute's stale
values out of `text_01`. (For an entry removed after the schema's baseline the
generation ledger still refuses that binding at `apply-schema`, `#741`; an
entry from before the baseline has only this file to protect it.) The third reserved resource, the folded parquet column,
needs no separate field — it is derived from the attribute name, which this
recipe already requires you to restore.

This is the one hand-edit the ledger sanctions, and it is not the unsupported
case described above: the schema no longer declares the property, so the next
`generate-attributes` run finds nothing to re-add and keeps the marker. Once the
entry exists, the reuse guard protects the id, the main column and the folded
parquet column, and `validate-schema-consistency` reclassifies its preserved rows
as informational (`#341`).

Two things to expect. The entry is now subject to full-ledger validation, so if
that `attributeID`, that `column_binding.col_name`, or that attribute name's
folded parquet column was already handed to a different attribute during the
pre-`#342` era, startup will fail naming both — that is pre-existing corruption
surfacing, not a regression, and the fix is to give the *newer* attribute an
unused id/column/name. And the `valueType` you record must be the one the stored
rows actually carry: get it wrong and a future re-add restores values through the
wrong physical column.

### Main-column ownership in the generation ledger (`#741`)

A main column's stored values carry no attribute: whichever attribute is bound
to `integer_01` reads everything in it. The `#342` startup guard protects a
retired attribute's column only while its entry is in
`<schema>_attributes.json`. The generation ledger
([Generations](./schema-evolution.md#generations)) does not depend on the
file: every generation carries a removed attribute's entry, and the ledger
keeps every earlier generation. `apply-schema` uses both to enforce one rule
per schema: **a main column is never handed from one attribute to another.**

`apply-schema` refuses a declaration that

- binds an attribute to a main column it does not already hold, when any
  recorded generation of the schema bound a different attribute to that
  column; or
- keeps active an attribute that shares a main column: one the ledger has
  recorded on a column it has also recorded for a different attribute (below).

How the earlier holder's entry looks now makes no difference. It may be
hand-deleted from the file, edited to another column or to EAV-only, retired,
re-added and moved away in an earlier apply, or moved away in this same apply;
the column still holds its values. Two attributes exchanging columns are
refused for the same reason. A refusal records nothing for any schema and
leaves every active generation where it was:

```text
schema orders (id 100) attribute y (id 2): main column integer_01 holds the stored values of attribute x (id 1, retired, not in the attributes file, recorded on it since generation 1), and y would read them as its own; a main column is never handed to another attribute, and removing or editing an entry does not release the column it was recorded on. Bind y to a main column no other attribute has held, or leave it EAV-only
```

Still allowed: binding an attribute to a main column no other attribute of the
schema has held, keeping a binding, moving an attribute off a column, and
returning an attribute to a column only it has held.

**There is no release.** A main column the ledger has recorded for an
attribute stays that attribute's, even if no value was ever written to it,
because the rule is judged from ledger entries alone, like the rest of D2:
`apply-schema` reads no stored value for it, so no verdict rests on a count
that a running writer could change a moment later. `entity_main` has two or
three columns of most types, so plan for it: a rename of a bound attribute (a
removal plus an addition under a new id) needs a column no attribute has
held, or the new attribute stays EAV-only. Emptying a column and releasing it
would be an explicit migration, which does not exist yet (`#730`).

The rule covers the columns an attribute's values are written to. A binding to
a system column (`ltbase_created_at` and the like) is a read-only alias of a
value the writer sets itself, so the ledger lets any number of entries alias
one; the `#342` guard still refuses two such entries in one attributes file.

**Columns an earlier release let two attributes share.** A release before
`#741` could record two histories in which one main column holds values of
two attributes:

- *A recorded conflict.* `x`'s entry was hand-deleted, the ledger carried it
  forward as retired on `integer_01`, and `y` was bound to `integer_01`. A
  process from before the removal declares `x`, one from after it declares
  `y`, the generation contains both declarations, and both write the column.
- *A completed handover.* One apply moved `x` off `integer_01` and bound `y` to
  it. The active generation records the column for `y` alone, but `y` reads
  whatever `x` left in rows not written since. A process that kept running on
  the earlier declaration across that apply went on writing `x` into the
  column, and read `y`'s values there as `x`'s.

In both, the values also reached parquet. The lakehouse stores an attribute
under its name, not under its main column, so a flush writes the column's
value under the name of whichever attribute the flushing process declared
there: a row of `x`'s flushed under `y` carries `x`'s value as `y`, and a
federated read serves it as `y`'s until the row is next written. Moving
either attribute to other storage changes none of that.

`apply-schema` therefore treats every attribute recorded on such a column as
a **sharer**, judged from the ledger's history, not from the active
generation alone, and nothing is grandfathered:

- The server, the Lambda entrypoint, `cdc-flush` and `cdc-init` refuse to
  start while the active generation records a sharer as active, whatever they
  declare, and on any declaration that holds a sharer as active, even once
  the active generation has retired it (a differing retired flag is otherwise
  admitted):

  ```text
  an attribute shares a main column with another attribute:
    schema orders (id 100): active generation 2 records y (id 2) as active, and the ledger has recorded main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2); such an attribute may read values another attribute wrote, and only runs retired. Run apply-schema, which names every attribute to retire, apply that repair, and start every process on the repaired declaration
  ```

- `apply-schema` refuses every declaration that keeps a sharer active, the
  unchanged files included, wherever the sharer is now stored, with one line
  per sharer:

  ```text
  schema orders (id 100) attribute y (id 2): the ledger has recorded main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2); nothing shows which stored value is whose, and y may have read and flushed another attribute's values, from the column and from parquet objects that hold them under its name, so it is never active again. Repair: declare y retired, with id 2 and type integer, and every other attribute recorded on the column likewise, and apply; that moves and deletes no stored value, and no attribute reads any of them afterwards. To keep values whose owner you know, read them with SQL and write them after the repair through the API to a new attribute, under a new name and id, on a main column no other attribute has held or EAV-only
  ```

- It also refuses binding any other attribute to the column (the first rule),
  and a new attribute under a sharer's name, folded as DuckDB resolves
  parquet columns: the objects flushed under that name may hold another
  attribute's values.

- An attribute an earlier release already recorded under a sharer's folded
  name is treated like a sharer. Say that release retired `x` and `y`, `x`'s
  entry was then hand-deleted, and a new EAV-only attribute `X` (id 3) was
  recorded. DuckDB resolves `X` to the parquet column `x` was flushed under,
  so a federated read of `X` serves the values those objects hold, some of
  them `y`'s. The data plane refuses to start while the active generation
  records `X` as active, whatever is declared, and on any declaration that
  holds `X` as active:

  ```text
  an attribute shares a main column with another attribute:
    schema orders (id 100): active generation 4 records X (id 3) as active under the parquet name of x (id 1), objects flushed under which may hold values another attribute wrote, and the ledger has recorded main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2); such an attribute may read values another attribute wrote, and only runs retired. Run apply-schema, which names every attribute to retire, apply that repair, and start every process on the repaired declaration
  ```

  `apply-schema` refuses every declaration that keeps `X` active, the
  unchanged files included. An attribute id keeps its name, so `X` cannot be
  renamed, only retired:

  ```text
  schema orders (id 100) attribute X (id 3): parquet objects store an attribute under its name, and the ledger has recorded main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2); objects flushed under x may hold values another attribute wrote, and X (id 3) would read them as its own; active generation 4 already records X under that name, and an attribute id keeps its name. Repair: declare X retired, with id 3 and type integer, and apply; that moves and deletes no stored value, and no attribute reads X's values or the objects flushed under x afterwards. To keep X's own values, read them with SQL and write them after the repair through the API to a new attribute, under a new id and a name no attribute recorded on a shared column has used
  ```

So check before upgrading the data plane: the new release's
`apply-schema -dry-run`, run against the deployment's `SCHEMA_DIR`, reports
every sharer and records nothing.

**The repair: retire every sharer.** The only declaration `apply-schema`
accepts for such a schema holds every sharer as retired, and every attribute
recorded under a sharer's folded name. A retired
attribute is never read, written, flushed or projected (`#342`), so after the
repair no value of the column is served under any attribute, in any tier:

- no attribute reads the column: the sharers are retired, and the first rule
  keeps every other attribute off it;
- no attribute reads a parquet copy flushed under a sharer's name: the
  sharers are never active again, an attribute already recorded under one of
  their names is retired with them, and no other attribute can take those
  names;
- no attribute reads a sharer's other storage: a sharer that moved, like `x`
  above, is retired with it.

Moving the sharers to new columns or EAV-only is refused because it is no
repair: each would keep serving its parquet copies, and `x` above would keep
serving what a process from before the handover flushed under its name.

1. Run `apply-schema -dry-run`. The refusal names every sharer, and every
   attribute recorded under a sharer's name.
2. In `<schema>_attributes.json`, mark each of them `"retired": true`. Keep
   its `column_binding` or remove it, as the `#342` guard allows: the file
   may hold at most one entry on a column. A sharer whose entry was
   hand-deleted needs nothing: the ledger already carries it as retired.
   Remove every index and unique-key declaration that names a sharer; a
   retired attribute cannot be indexed.
3. Run `apply-schema -dry-run`, then `apply-schema`. It reports the repair as
   a warning, one per shared column and one per attribute retired for a
   sharer's name, and stores the warnings on the generation it records.
4. Restart every process on the repaired declaration. The gate refuses any
   declaration that still holds a sharer as active, but it checks a process
   only when it starts.

**Writers that keep running across the repair.** A process that started
before the repair keeps reading and writing the sharers under its own
declaration until it stops: it may still serve a sharer's values to its own
callers, and it writes into the column and into the sharers' other storage.
No attribute of the repaired generation reads any of it, and a flush by a
process on the repaired generation exports no retired attribute, so the
repair holds whatever such a writer does. What it writes after the repair is
lost to the API, though not deleted, so stop or restart writers promptly.

**What the repair does to stored values: nothing.** It records ledger entries
and reads, moves, clears and rewrites no row of `entity_main`, the EAV table,
`change_log` or parquet. Every value stays where it was stored, readable by
SQL and by no attribute. The ledger cannot tell which attribute wrote which
value, and neither can the tool, which is why it copies nothing. To keep
values whose owner you know, read them with SQL and write them after the
repair through the API to a new attribute: a new name and a new id, on a
main column no other attribute has held or EAV-only. Do not update
`entity_main` by hand for this: a direct update writes no `change_log` row, so
a flushed row would keep serving its old parquet copy and CDC would have
nothing to publish.

**Limits.**

- The ledger's history starts at the schema's baseline (`baseline-schema`, or
  generation 1 from `init-db`). A removal or a handover from before it left no
  entry in any generation, so `apply-schema` cannot refuse the reuse of that
  column, and the gate cannot see the sharers. Check the schema files' version
  history before binding a main column that no entry claims, as for an
  `attributeID`.
- Retiring both attributes of a handover is strict. `x` loses its own values
  in its new storage too, because nothing shows that no process flushed `y`'s
  values under `x`'s name during the handover.
- `drop-schema` deletes a schema's ledger together with its rows, so a
  re-registered schema starts a new history.

### Storage-column mismatches

Example validator output:

```text
- numeric/date/bool attributes stored in value_text: schema_id=100 attr_id=2 rows=3
```

This means the row uses the wrong physical value column for the declared `valueType`.

Fix by rewriting the bad rows into the correct column and clearing the wrong one.

### Column bindings to unknown entity_main columns (`#557`)

Example validator output:

```text
- column bindings to unknown entity_main columns: schema=contact attribute nick (valueType text) binds to unknown main column text_99: column_binding.col_name must be one of ltbase_schema_id, ltbase_row_id, ltbase_created_at, ltbase_updated_at, ltbase_deleted_at, ltbase_created_by, ltbase_deleted_by, ltbase_updated_by, text_01, text_02, text_03, text_04, text_05, text_06, text_07, text_08, text_09, text_10, smallint_01, smallint_02, smallint_03, integer_01, integer_02, integer_03, bigint_01, bigint_02, bigint_03, double_01, double_02, double_03, uuid_01, uuid_02
```

The `column_binding.col_name` is not an `entity_main` column. Before the
guard, the binding loaded (a name like `text_99` or `foo` classifies as a
text column by prefix) and every write to the attribute failed with
`unsupported column`, while reads never returned it. The server now refuses
to load the schema; fix the attributes file before deploying:

- rebind the attribute to a listed column of the right family (e.g.
  `text_04`), or
- drop the `column_binding` so the attribute lives in EAV.

No stored value can exist under the bad name, so no data migration is needed.

The admitted set in the message is the one `entity_main` column set: the
`init-db` DDL, the `forma.MainColumn*` constants and the runtime's column list
(`internal/model/columns.go`, which the writer, the read projection and the
CDC column order derive from) all state it, and tests pin the three together
(`#585`). Before `#585` the DDL also created `bigint_04`, `bigint_05`,
`double_04` and `double_05`, which the runtime never wrote, projected or
flushed; a database initialised by an older build still carries them as
empty columns, and a binding to one of them is refused like any other
unknown name. They can be dropped or left in place. The v0.2.0 constants
`forma.MainColumnBigint04`, `MainColumnBigint05`, `MainColumnDouble04` and
`MainColumnDouble05` still compile, marked `Deprecated`, so a dependent
build does not break on update; a binding built from one is refused at
registration with the same error. Rebind to `bigint_01..03` or
`double_01..03` before the next breaking release removes them.

### Attribute names that are entity_main columns (`#470`)

Example startup or validator error:

```text
attributes file schemas/lead_attributes.json: schema lead: attribute "text_02" is named after entity_main column "text_02": conditions and sorts resolve that name to the physical column, not the attribute, so they would silently filter and order on a different value; rename the attribute
```

An active attribute may not be named after an `entity_main` column
(`text_01`..`text_10`, `smallint_0n`, `integer_0n`, `bigint_0n`,
`double_0n`, `uuid_0n`, `ltbase_*`), nor carry a name that folds onto one
(`Text_02`, `text.02`, `[text_02]`). The rule applies whether the attribute
lives in EAV or is bound to a column, the same one or another. Before the
guard such a schema loaded and its values were stored and read back
correctly, but conditions on the attribute were silently wrong: hot-tier
`Query` and `CrossSchemaSearch` filtered on the physical column
(`m."text_02"`, NULL or another attribute's value, or `m."integer_02"` for an
`integer_02` bound to `integer_03`). The federated attach template retired in
`#858` also sorted on the outer select's column alias instead of the
attribute. The parquet-only statement that replaced it sorts on the
attribute's own column, so on a current build only the PostgreSQL side
misfilters. The runtime loaders, the file
registry and `validate-schema-consistency` (binding checks deferred or not)
all refuse the schema; nothing is grandfathered. A caller-supplied
`SchemaRegistry` is checked too: the factory refuses one that serves such a
name, or one of the reserved system and dedup names (`row_id`, `rn`,
`ltbase_created_at`, ...), at startup and on every attribute-cache read.

Check deployed schemas before upgrading: the new build's
`validate-schema-consistency` fails on such a schema the same way. The fix is
a rename, which the ledger treats as a removal plus an addition (`#342`), and
it has to be prepared on the build you are upgrading from, because a retired
attribute reads as absent and the new build will not load the schema while
the old name is active. Each declaration edit below follows
[the schema evolution procedure](schema-evolution.md#generations): on a
deployment with the generation ledger (`#733`), `generate-attributes` only
changes files, and an edit takes effect only once `apply-schema` has recorded
it and the data plane has been rolled onto the new `SCHEMA_DIR`, in that
order.

1. Still on the old build, add the property under a new name to
   `<schema>.json` and run `generate-attributes`, which gives it a fresh
   `attributeID`.
2. Activate the addition on the old build. Record the declaration with
   `apply-schema`, then roll the old build's servers, Lambda functions and
   CDC runs onto the new `SCHEMA_DIR`. Do not roll first: until the active
   generation records the new `attributeID`, the data-plane gate
   (`schemaledger.Contained`) refuses to start a process that declares it.
   Processes still on the previous `SCHEMA_DIR` keep running while you roll,
   because lacking an attribute the active generation holds is allowed,
   except a CDC run on a build with #742: it refuses the schema
   (`ErrDeclarationIncomplete`) until it is rolled, since it would publish
   rows without the new attribute, and the rows stay queued meanwhile. A
   deployment without the ledger has no `apply-schema`: roll the new
   `SCHEMA_DIR` directly.
3. Copy each row's value across with an application-level backfill (read
   the row, update it with the new attribute). Reads and writes of the old
   attribute's own value are correct on the old build; only conditions on it
   were wrong.
4. Move clients to the new name.
5. Delete the old property from `<schema>.json` and run `generate-attributes`
   again: it keeps the old entry as `"retired": true` with its `attributeID`,
   `valueType` and `column_binding` (see
   [Removing an attribute](#removing-an-attribute-342)). The retired entry is
   exempt from this rule because no condition, sort or projection reads it.
6. Apply the retirement before the upgrade. Record it with `apply-schema` and
   roll the old build onto this `SCHEMA_DIR`, as in step 2, so the active
   generation the new build starts against already holds the old name as
   retired.
7. Upgrade, with the `SCHEMA_DIR` from step 5. An old build that predates
   the ledger also needs
   [Upgrading an existing deployment](schema-evolution.md#upgrading-an-existing-deployment)
   at this point; its baseline records the step 5 declaration.

### valueType/column-encoding binding mismatches (`#459`)

Example validator output:

```text
- valueType/column-encoding binding mismatches: schema=log attribute leadId (valueType text) cannot round-trip through main column uuid_02 (uuid column, encoding default): text binds only to text columns (default encoding)
```

The attribute's `valueType` and its `column_binding` disagree about the
physical encoding. Before the guard, such a write answered a redacted 500
(text into a uuid column) or silently dropped the value (text into a numeric
column). The server now refuses to load the schema; fix the attributes file
before deploying:

- rebind the attribute to a column of the right family (e.g. `text_02`), or
- change `valueType` to what the column stores (e.g. `uuid`) if every stored
  and admissible value already has that shape.

Existing rows in the old column are not moved by either change; migrate them
with SQL first if they must survive. For the shipped `log` schema, which #459
rebound `leadId` from `uuid_02` to `text_02` and `visitId` from `uuid_01` to
`text_03`:

```sql
-- shipped `log` schema: leadId uuid_02 -> text_02, visitId uuid_01 -> text_03
UPDATE entity_main
   SET text_02 = uuid_02::text
 WHERE ltbase_schema_id = <log schema id> AND uuid_02 IS NOT NULL;
UPDATE entity_main
   SET text_03 = uuid_01::text
 WHERE ltbase_schema_id = <log schema id> AND uuid_01 IS NOT NULL;
-- NULL the old columns once the new binding is live
```

Parquet tiers (delta/base) are keyed by attribute name, not by main column, so
they need no rewrite. The shipped `cmd/server/schemas/log_attributes.json`
itself was rebound in #459; a deployment still carrying the old copy must apply
this migration before upgrading, or the server refuses to load the schema.

Admitted pairs: `text`→text; `uuid`→uuid; `smallint`/`integer`/`bigint`/`numeric`
→ smallint/integer/bigint/double (a value that does not fit the column's
width is refused at write time as invalid input); `date`/`datetime` (whose
logical value is epoch milliseconds: input finer than a millisecond is
floored to the millisecond before any destination rule judges it, #589)
→bigint (`unix_ms` or default, the full int64 epoch-ms range, which the HTTP API
renders as an epoch-ms string outside years 0000-9999, #591) or text (`rfc3339`, an
RFC 3339 string in UTC with three fractional digits within the layout's
four-digit year: a value outside 0000-01-01T00:00:00.000Z to
9999-12-31T23:59:59.999Z is refused rather than stored as an image the RFC 3339
reader cannot parse, #582, #842; the encoding was named `iso8601` and kept whole
seconds before #842, see `docs/rfc3339-storage-contract.md`); `bool`→smallint (`bool_smallint`) or text
(`bool_text`); `list` never binds. An unbound `date`/`datetime` keeps the
float64 image in `eav_data.value_numeric` and admits |millis| ≤ 2^53, refusing
anything past it as invalid input; the read judges a stored image by the same
rule (`#592`, see
[Date images the read path refuses](#date-images-the-read-path-refuses-592)).

Some refused pairs do store and read back losslessly on the Postgres path:
`uuid`→text, `bool`→smallint/integer/bigint/double with the default encoding,
and `date`/`datetime`→double with the default encoding. They are refused as a
matter of policy, not because stored data is at risk: the filter rendering
and the DuckDB projection key on the declared type and the encoding, so a
`bool` with the default encoding is compared as text `'1'`/`'0'` and a `uuid`
attribute is projected from a UUID-typed column. If a deployment carries one
of these shapes, no row is corrupted; rebind with the explicit encoding
(`bool_smallint`, `bool_text`, `unix_ms`) or to the column family the
valueType names, and migrate the existing column values with SQL as above.

### smallint/integer aliases of system timestamp columns (`#745`)

Example validator output:

```text
- smallint/integer aliases of system timestamp columns: schema=contact attribute created (valueType integer) binds system column ltbase_created_at with a declared type too narrow for the column's epoch-millisecond stamps (#745): declare it bigint, numeric, date or datetime to read the stamp, or bind it to a smallint, integer, bigint or double column to hold values of its own
```

The attribute aliases a system timestamp, which holds the store's own epoch
milliseconds (about `1.7e12`), past both the `smallint` and the `integer`
range. The column matrix admitted the pair, since the column is a `bigint`,
but no write ever reaches a system column to judge the width, so every read
of the alias answered a wrapped value (`-2147483648` on amd64) instead of the
stamp. The server now refuses to load the schema, and an already-registered
one is not grandfathered; fix the attributes file before deploying:

- redeclare the attribute `bigint` or `numeric` and run `apply-schema`: a
  widening under the same binding, which the ledger allows
  ([schema evolution](schema-evolution.md)), and which needs no data change.
  The alias reads the system column's stamp, which the wider type admits. An
  `eav_data` record the attribute keeps from before it was bound to the
  system column is reported separately
  ([Records kept from before an EAV-to-bound promotion](#records-kept-from-before-an-eav-to-bound-promotion-742)); or
- if the attribute was meant to hold values of its own, add a new attribute
  bound to a `smallint_*`, `integer_*`, `bigint_*` or `double_*` column, or
  left in EAV. Moving the binding and the type in one apply is refused.

A `bigint`, `numeric`, `date` or `datetime` alias of these columns, and a
`smallint` or `integer` alias of `ltbase_schema_id` (which holds a smallint),
are not affected.

### Scalar rows under list attributes (`#372`)

Example validator output:

```text
- scalar rows stored under list attributes in eav_data_dev: schema=lead schema_id=100 attr_id=18 attribute=tags rows=7
```

The attribute's metadata now says `valueType: list` (typically because the
schema property changed from a scalar to an array and `generate-attributes` was
re-run before `#732`, which now refuses that change), but these rows still hold the value the way a scalar is stored: one row
with `array_indices = ''` and a non-NULL value column. List elements are stored
one row per element with `array_indices` set to the element index (`'0'`,
`'1'`, ...). The write path has rejected a scalar body for an array property
since `#314`, so such rows are always pre-existing data, never new writes.

The row is not lost, but the tiers disagree on its shape until it is rewritten:
the OLTP read returns the scalar (`"alpha"`), and so does the federated hot
leg, which reads through it, while the parquet export returns a one-element
list (`["alpha"]`). Before `#372` the DuckDB tiers returned `[]` instead, silently dropping the value. The
one-element list assumes the value sits in the storage column the list's items
type uses; a legacy value in the other column (a text value under a numeric
list, or the reverse) reads as `[null]` on the DuckDB tiers and is reported by
the storage-column checks above as well as by this one, so fix the column
first and then promote the row.

The explicit empty-list marker (`#204`), which is the same key with **both**
value columns NULL, is a supported state and is never reported here.

Inspect the rows:

```sql
SELECT schema_id, row_id, attr_id, array_indices, value_text, value_numeric
FROM eav_data_dev
WHERE schema_id = 100 AND attr_id = 18 AND array_indices = ''
  AND (value_text IS NOT NULL OR value_numeric IS NOT NULL)
LIMIT 50;
```

Fix by promoting each scalar row to element `'0'` of its list. The primary key
is `(schema_id, row_id, attr_id, array_indices)`, so guard against an entity
that already has an element `'0'` (a list written after the flip while the
legacy row was left behind); those rows need a decision per entity, not a
blanket update:

```sql
UPDATE eav_data_dev AS s
SET array_indices = '0'
WHERE s.schema_id = 100 AND s.attr_id = 18 AND s.array_indices = ''
  AND (s.value_text IS NOT NULL OR s.value_numeric IS NOT NULL)
  AND NOT EXISTS (
    SELECT 1 FROM eav_data_dev AS d
    WHERE d.schema_id = s.schema_id AND d.row_id = s.row_id
      AND d.attr_id = s.attr_id AND d.array_indices = '0'
  );
```

Until that per-entity decision is made, the DuckDB tiers read a mixed entity as
the real elements in index order followed by the legacy value last
(`["e0", "e1", "legacy"]`): the empty index casts to NULL, which the ordered
aggregate places after every element index. The position is deterministic but
carries no meaning, so do not read it as the entity's intended list.

After the rewrite, re-run the validator. A direct SQL rewrite does not stamp
`change_log`, so an entity that was already flushed keeps its last exported
value until its next write re-flushes it. That is harmless for exports made
after `#372`, which already carry the one-element list the rewritten row
produces; parquet written before `#372` holds `[]` for the row and serves that
from the warm/cold tiers until the entity is written again.

### Array elements under scalar attributes (`#922`)

Before `#696`/`#924`, report-only update validation let an array through to an
EAV scalar: `{"name": ["a"]}` stored an element record at
`array_indices = '0'`, which reads back as `["a"]`. The write path now refuses
such an update, but rows stored before it keep the array, and an update that
does not address the attribute writes it back unchanged
([error-handling.md](error-handling.md)). `census-scalar-shapes` counts them.
It is a census, not a pre-flight check: it is not part of
`validate-schema-consistency`, and it changes nothing.

```bash
go run ./cmd/tools census-scalar-shapes -schema-dir schemas \
  -schema-table schema_registry -eav-table eav_dev
```

It loads the schemas the way the server does (the generation gate included),
then, in one read-only, repeatable-read transaction, checks that the schema
directory holds each schema's active generation and reads every EAV record
with a non-empty `array_indices`. The gate alone is not enough for a census:
it admits a declaration older than the active generation, which lacks the
attributes `apply-schema` added since, and it does not judge the JSON Schema
document the census reads ancestry from. So the census compares each loaded
declaration's content hash (over both files) with the one the ledger records
for the active generation, and when one differs, or a schema has no
baseline, it does not run: it exits 1 naming the schema, the active
generation and every active attribute the directory does not declare, whose
records it would otherwise have counted as outside the census. Point
`-schema-dir` at the declarations `apply-schema` recorded last. The registry
loads before that snapshot begins, so in the same snapshot the census also
compares the schema registry table's schema names and ids with the schemas
the registry loaded: a schema registered in between (by `init-db` or
`apply-schema`) may already hold records the census would count as outside
it, and one unregistered or renumbered in between is refused likewise. When
the two sets differ the census exits 1 naming each schema; run it again. A
non-empty `array_indices` is not an anomaly by
itself: the writer stores one index per array of objects it crosses, so
`items.parts.code` under `items[]` and `items[].parts[]` legitimately holds
`'0,1'`. A record is a **verified anomaly** only when its attribute is a scalar
and it holds more indices than the attribute's `ArrayAncestors`. List
attributes are not censused. Records under an unregistered schema, a retired
attribute or an unknown `attr_id` are counted as outside the census
(`validate-schema-consistency` reports those).

Where the metadata cannot say how many indices an attribute allows, its records
are reported as **unknown**, separately, and are not counted as anomalies:

- a dotted attribute of a schema whose ancestry the registry did not derive
  (`#705`, `#937`; the reason names the attributes the document does not
  resolve). A top-level attribute has no ancestor either way, so its depth is
  still known;
- records of an attribute under ancestors that may be an object as well as an
  array (a `type` list including `"object"`, no `type`, or a `$ref` the census
  does not follow, `#923`). Each such union in its object branch stores one
  index fewer, so with `k` of them over `n` ancestors a legitimate record holds
  between `n - k` and `n` indices, and a record at any depth from `n - k + 1`
  to `n` may be an element under the scalar or a legitimate value: all those
  depths are unknown. With two unions, a record at depth 1 is unknown though
  `n` is 2. `["array", "null"]` has no object branch and is not ambiguous.
  Records past `n` are still verified anomalies.

The report names every such attribute, with its unknown depths and the reason,
in its own list ahead of the counts, whether or not it holds any record, so an
unresolved attribute with no indexed record is still identified. Such an
attribute alone does not make the census exit 2; only a record does.

Example output:

```text
Attributes whose ancestry the metadata cannot resolve (listed whether or not they hold records): 1
- schema=visit schema_id=101 attribute=contact.name attr_id=2 storage=eav allowed_depth=unknown unknown_depths=all
    reason: the registry did not derive schema visit's array ancestry: its document does not resolve contact.name
Verified anomalies: 3 record(s) under 2 attribute(s)
- schema=order schema_id=100 attribute=items.sku attr_id=4 storage=eav allowed_depth=1 records=1 rows=1 depths=2:1
    example: row_id=eff6e4b8-36ca-4a45-a08a-516e88f20923 array_indices="0,0" value_in=value_text
- schema=order schema_id=100 attribute=name attr_id=1 storage=eav allowed_depth=0 records=2 rows=1 depths=1:2
    example: row_id=eff6e4b8-36ca-4a45-a08a-516e88f20923 array_indices="0" value_in=value_text
Unknown (the metadata cannot resolve the attribute's ancestry; not counted as anomalies): none
```

`rows` counts the entity rows holding the attribute's records; the summary
line gives no row total, since one row can hold records under several
attributes. Examples are sanitized: a record's key and the column holding its
value, never the value (`-examples`, default 5 per attribute, 0 for none). An
attribute whose schema document declares an array while its attributes entry
is a scalar is annotated: such records may be a list the attributes entry
describes wrongly (an entry written before `#204`) rather than elements an
update stored.

The summary line splits the scalar attributes into those with every index
depth known and the unresolved ones the list names, by cause: underived
ancestry, or a union ancestor.

Exit status: 0 when nothing is reported, 2 when any verified or unknown record
is, 1 when the census did not run. An environment it cannot reach, a registry
it cannot load, a schema directory that is not the active declaration, a set
of registered schemas that changed after the registry loaded or a table it
cannot read exits 1 with
`census not performed: ...` naming the target, so it is never reported as
holding no anomalies. Repairing what the census finds is out of its scope.

### EAV integer values past their declared width (`#501`)

Example validator output:

```text
- smallint/integer EAV values outside the declared range or non-integral, which the OLTP read refuses, whose parquet copy also predates the #384 storage-width export, in eav_data_dev: schema=lead schema_id=100 attr_id=14 attribute=qty declared=integer row_id=6f1c… value=4294967296 last_flushed_at=1756300000000
- smallint/integer EAV values outside the declared range or non-integral, which the OLTP read refuses, in eav_data_dev: schema=lead schema_id=100 attr_id=14 attribute=qty declared=integer row_id=91d2… value=1.5
- bigint EAV values outside ±2^53 (the float64-exact range) or non-integral in eav_data_dev: schema=lead schema_id=100 attr_id=15 attribute=big declared=bigint row_id=0b7e… value=9007199254740994
- bigint values in double columns outside ±2^53 (the float64-exact range) or non-integral in entity_main_dev: schema=lead schema_id=100 attr_id=16 attribute=ratio declared=bigint row_id=3c9a… column=double_01 value=9007199254740994
- smallint/integer values in wider bound columns outside the declared range or non-integral, which the OLTP read refuses, in entity_main_dev: schema=lead schema_id=100 attr_id=17 attribute=cnt declared=integer row_id=5d2e… column=double_02 value=1001.5
```

`eav_data.value_numeric` is an unconstrained `NUMERIC`. Before `#384` the write
path accepted an EAV-only `smallint`/`integer`/`bigint` value that did not fit
the declared width (`4294967296` under `integer`, `1.5` under anything). Since
`#384` the write path rejects such values, but rows written earlier are still
there. For `bigint` the funnel judged the exact int64 rather than the float64
image `eav_data` stores until `#590`: a value past 2^53 was accepted and
stored rounded to its float64 image (`9007199254740993` as
`9007199254740992`; an int64 from `9223372036854775296` (2^63−512) up as
`9223372036854775808`, 2^63, which `#612` had already refused). Since `#590`
the funnel admits exactly `[-9007199254740992, 9007199254740992]`, the range
the image keeps exactly, and the census reports every stored `bigint` outside
it. The census lists every such row, one line per stored element
(`array_indices` is shown for list items), each as a failure:

- **smallint/integer out of contract.** A value that is a fraction, outside
  the declared range (`[-2147483648, 2147483647]` for `integer`,
  `[-32768, 32767]` for `smallint`), `NaN`, or an infinity, judged exactly on
  the stored NUMERIC text, so the type's own bounds are never reported. Since
  `#729` the OLTP read refuses the row with a server error naming the schema
  id, the row, the attribute and the image, and an update that leaves the
  attribute out fails the same way and changes nothing. Before `#729` the read
  converted the value (`4294967296` read as `-2147483648` on amd64, `1001.5` as
  `1001`), and an unrelated update wrote the converted value back. The census
  covers the `eav_data` rows a column-bound `smallint`/`integer` kept from
  before an EAV-to-bound promotion too; their lines name no column. No read
  decodes such a row since `#742`, but it has no lossless image in the
  column, so `repair-retained` lists it instead of moving it
  ([Records kept from before an EAV-to-bound promotion](#records-kept-from-before-an-eav-to-bound-promotion-742)).
- **bigint out of contract.** A `bigint` value past ±2^53 or with
  a fraction. One past 2^53 was rounded on the write, so no route can recover
  the caller's value; every route reads the rounded image. One past int64 or
  with a fraction is exported through `TRY_CAST(value_numeric AS BIGINT)` to
  NULL or a rounded value, which the parquet tiers serve, and the OLTP route
  refuses the read with an error naming the attribute and row (before `#590`
  it converted through Go's `int64()`, whose result past int64 depends on the
  platform). The federated hot leg reads an unflushed row through the OLTP
  reader, so a federated page that holds one fails the same way. A re-flush reproduces the same
  image, so only rewriting the value repairs it.

A `smallint`/`integer` row is reported whatever its flush state: pending,
never exported, or exported at any time. Before `#729` the census reported
only a row whose parquet copy disagreed with Postgres, treating the Postgres
value as the truth a re-flush would restore. The OLTP read now refuses that
value, so the Postgres value is the defect, and a re-flush would only export
it again.

**The cutover** (`--width-export-cutover`) is the time from which every
`cdc-flush` run used the `#384` export: the first flush of the first build
carrying `#384`, or any later time you are sure of. It changes no verdict. A
`smallint`/`integer` row last flushed before it is labeled "whose parquet copy
also predates the #384 storage-width export": that flush exported the value
through `TRY_CAST(value_numeric AS INTEGER/SMALLINT)`, so the copy holds NULL
(out of range) or a rounded value (`1.5` → `2`), and the federated route
serves that copy, not a refusal, until the repair's flush replaces it.
Compaction only merges parquet, so it never repairs the copy.

**Repair the smallint/integer class** by rewriting the value through the API,
naming the attribute, with a whole number inside the declared range you choose
yourself; Forma does not pick one. An update that names the attribute
discards the stored value without decoding it, so it succeeds over any image
and keeps the attributes it does not name. An update replaces a list as a
whole, so repair a list item by sending the whole list. The write stamps
`change_log`, so run `cdc-flush` afterwards: its export has a newer `ver_ts`
than any stale copy, which therefore loses the merge on the warm and cold
tiers. Then re-run the validator to confirm the report is clean.

`--requeue-stale-width-exports` is retired. Before `#729` it re-flushed rows
whose parquet copy was stale, so the federated route would serve the Postgres
value. Since the Postgres value is now the defect, a requeue repairs no
finding: the flag is still accepted, so scripts that pass it keep running, and
it prints why it requeued nothing.

A direct SQL `UPDATE` of `eav_data` is not a repair: it does not stamp
`change_log`, so the row stays out of the dirty set and the warm and cold
tiers keep serving their old copy.

**Repair the bigint class** by rewriting the value through the API as an
integral value from `-9007199254740992` to `9007199254740992`. That is the
range the write funnel accepts for an EAV-only `bigint` (`#590`): `eav_data`
keeps only the float64 image, which is exact within ±2^53 and rounded past
it. An API write stamps `change_log`, so the next flush re-exports the entity.
Decide per row whether the value was meant to be clamped, rounded, or moved to
a `numeric` attribute (or to a column-bound `bigint`, which keeps the full
int64 range). Name the attribute in the update itself, nested
(`{"contact":{"total":42}}`) or as its literal dotted key
(`{"contact.total":42}`), under any `required_policy`. An update never decodes
a stored value its written row discards, so an update naming the attribute
repairs every image the census reports and keeps the attributes it does not
name. That includes one past int64 or with a fraction, which the read itself
refuses. An update replaces a list as a whole, so repair a list item by
sending the whole list. An update
that leaves the attribute out merges into the document the OLTP route reads,
so it re-submits the stored value. A whole image past 2^53 is refused as
invalid input that names the attribute and its image. One past int64 or with a
fraction fails the read as a server error that names the attribute and the
row. Either way, the unrelated update is blocked until the attribute is
rewritten.

**A `bigint` bound to a `double_*` column** holds the same contract since
`#590`. The column keeps only the float64 image, so the funnel admits ±2^53,
an unrelated update is blocked over a stored value outside that range, and an
update naming the attribute repairs it. The census scans these columns too
(`#618`). For every attribute with `valueType` `bigint` and a
`column_binding.col_name` of `double_01`..`double_03`, it reads that column of
`--entity-main-table` and reports each row whose value is a whole number past
±2^53, a fraction, `NaN`, or an infinity. The comparison is exact, because
2^53 is a float64, so `±9007199254740992` and every whole number between them
are never reported. Each line is a failure of the bigint class and names the
schema, the attribute, the row, and the column (`column=double_01`). `value`
is the stored float64 in plain digits (`9223372036854775808` for 2^63), or in
exponent form from 1e21 up. `last_flushed_at` is shown when the row has been
exported, as for an EAV line.

The census needs `--entity-main-table` whenever a schema declares such a
binding, and since `#708` also whenever one binds a `smallint` or `integer` to
a wider column, so a validator run that passed before can now stop on an
empty table name. With an empty table name it stops with an error naming the first
such attribute instead of skipping the scan. Without such a binding the
census does not read the table.

Repair each reported row the same way as an EAV `bigint`: rewrite the value
through the API, naming the attribute. A re-flush does not change what the
column holds, so it repairs nothing. What the routes serve until the repair depends on the image. A whole
number past ±2^53 inside int64 reads as the stored value on every route. Any
other image is refused by the OLTP route with an error naming the attribute
and the row. The federated route reads a parquet copy the way the CDC
export writes it, `TRY_CAST(<column> AS BIGINT)` (`#627`): a fraction rounds
half to even (`1000.5` reads `1000`, `1001.5` reads `1002`), and an image
past int64, `NaN`, or an infinity reads as an absent attribute. The
federated hot leg reads an unflushed row through the OLTP reader, so a
federated page that holds it fails as the OLTP route does, until the row is
flushed or repaired. Until `#857` made the `pgx` hot leg the default, the
`attach` hot leg read such a row the export's way, so federated queries
answered the same for it before and after its flush; before `#627`, such an
image failed every federated query that reached the unflushed row.

**A `smallint` or `integer` bound to a wider column** (`bigint_*` or
`double_*`, or `integer_*` for a `smallint`) holds its declared type's
contract (`#708`). The write funnel admits only a whole number inside the
declared range, so anything else in the column is history. The census reads
the bound column of `--entity-main-table` for every such attribute and
reports each row whose value is a fraction, outside the declared range
(`[-2147483648, 2147483647]` for `integer`, `[-32768, 32767]` for
`smallint`), `NaN`, or an infinity. The comparison is exact, so the type's
own bounds are never reported:

```text
- smallint/integer values in wider bound columns outside the declared range or non-integral, which the OLTP read refuses, in entity_main_dev: schema=lead schema_id=100 attr_id=17 attribute=cnt declared=integer row_id=5d2e… column=double_02 value=1001.5
```

Each line is a failure. Until the row is repaired the
OLTP route refuses it with a server error naming the schema id, the row, the
attribute, the column, and the stored image. An update that leaves the
attribute out fails the same way and changes nothing. Before `#708` that read
converted the image (`1001.5` read as `1001`, and `4294967296` as
`-2147483648` on amd64),
and an unrelated update wrote the converted value back. The federated route
reads a parquet copy at the declared type through `TRY_CAST` (`#627`): a
fraction rounds half to even, and a value out of range, `NaN`, or an infinity
reads as absent. The unflushed row reads through the OLTP reader on the
federated hot leg too, so a federated page that holds it fails until the row
is flushed or repaired. The two routes answer differently for a
flushed row on purpose, until `#621` or a later decision unifies them. Repair the row by rewriting the
attribute through the API, choosing the value yourself. See
[Schema Evolution and Declared Types](./schema-evolution.md#d1-invalid-legacy-integer-images-on-oltp-reads-708).

### Records kept from before an EAV-to-bound promotion (`#742`)

An attribute bound to a main column is read from that column alone, on every
route. An `eav_data` record under its id was written while the attribute was
EAV-only. `apply-promotion` fills the column from such records before it
records the binding and keeps them, so after a promotion every one of them is
mirrored by its column. A release before `#742` recorded the binding without
a backfill, and its whole-row read answered the record while its CDC export
and its filters read the column
([Schema Evolution](./schema-evolution.md#eav-to-bound-promotion-742)).

The validator judges each such record as `repair-retained` does and reports
two categories. A record the column does not hold is a failure, by row:

```text
- eav_data records kept from before an EAV-to-bound promotion that the attribute's main column does not hold, in eav_data_dev:
  schema=orders schema_id=100 attribute=qty row_id=… : main column integer_01 is NULL and the record holds 7
- eav_data records kept from before an EAV-to-bound promotion that the attribute's main column does not hold, in eav_data_dev:
  schema=orders schema_id=100 attribute=qty row_id=… : main column integer_01 holds 5 and the record holds 9; every route refuses the row until --keep-column deletes the record or --keep-record moves its value into the column
```

| the line says | what each tier answers | repair |
|---|---|---|
| the column is NULL and the record holds a value | the OLTP read refuses the row, and so does every update of it; a parquet copy holds NULL | `repair-retained` moves the record into the column and queues the row for the next flush |
| the column holds one value and the record another | the OLTP read refuses the row, and so does every update of it, so no update deletes the record; a parquet copy holds the column's value | decide which is right: `repair-retained --keep-column` deletes the record, `repair-retained --keep-record` moves its value into the column and queues the row |
| the record has no lossless image (for example a fraction under `integer`) | the OLTP read refuses the row, and so does every update of it | behind a NULL column, correct the record by hand; beside a column that holds a value, `repair-retained --keep-column` deletes it |
| the attribute aliases a system column | the OLTP read refuses the row | declare the attribute EAV-only again with `apply-schema` to read the record, or delete it with `repair-retained --discard-aliased` |

A record the column already holds is informational, one line a schema:

```text
informational (not a failure):
- eav_data records kept from before an EAV-to-bound promotion that the attribute's main column already holds, in eav_data_dev:
  schema=orders schema_id=100 records=2; repair-retained --delete-mirrored removes them once every process runs the binding
```

A process still on a declaration from before the binding reads these
records, so delete them only after the data plane has rolled.

The validator lists at most 50 records of each kind a schema and counts the
rest; `repair-retained --dry-run` reports a schema's totals. It reads
`--entity-main-table` and `--eav-table` and writes nothing.

### Date images the read path refuses (`#592`)

Example validator output:

```text
- date/datetime images the read path refuses in eav_data_dev: schema=visit schema_id=100 attr_id=1 attribute=seenAt rows=2 (value_numeric must be a whole number with |value| <= 9007199254740992)
```

An unbound `date`/`datetime` (or a list of them) is stored in
`eav_data.value_numeric` as the float64 image of its epoch milliseconds,
which is exact within ±2^53 (`9007199254740992`, years -283457 to 287396).
Since `#592` the write path admits exactly that range and refuses anything
past it as invalid input. The OLTP read judges the stored digits, not a
float64 rounding of them, by the same rule: a whole number with |millis| ≤
2^53. A row that reads can therefore always be rewritten. That matters
because an update rebuilds the whole document and re-enters the write
funnel: an image the read accepted and the write refused would fail an
update that never mentioned the attribute, as the caller's invalid input.
The federated read applies the same rule to the value its projection
receives. A Parquet `BIGINT` reaches the projection with its digits intact,
and an unflushed row reads through the OLTP reader. The value the CDC export
writes into the Parquet copies is narrowed first: until `#621` the export
stages `NUMERIC` as a float64 (see below).

Before `#592` no rule judged the unbound destination. A row written earlier,
or edited by hand, can hold a whole number past 2^53, a fraction, `NaN`,
`±Infinity`, or a number past int64, and the Postgres read turned these into
a nearby instant, a truncated one, a wrapped one, or an absent attribute.
After the upgrade every OLTP read of such a row (a `GET`, and a list or query
the Postgres route serves), and every update that does not name the
attribute, fails with an operator-visible error, never a 4xx:

```text
datetime value of attribute 1 in value_numeric: stored value 9007199254740993 (287396-10-12T08:59:00.993Z) is outside the epoch milliseconds a float64 image keeps exactly (up to 9007199254740992, 2^53); rewrite it with an update that names the attribute, or bind the attribute to a bigint column (docs/schema-consistency-migration.md)
```

A fraction, `NaN` or an infinity reads as `… (not a whole number of epoch
milliseconds) names no epoch millisecond instant`. The error names the row and
the attribute, and the server never modifies the stored row. Run the
validator before upgrading. Its predicate is the read's own rule
(`transform.StoredDateImageRefusedSQL`), so it lists every attribute whose
rows the upgraded read refuses.

**The parquet tiers read these rows differently until `#621`.** The CDC
export stages `NUMERIC` as `DOUBLE` before any expression Forma renders, the
type the DuckDB Postgres scanner gave it before `#785`, so the Parquet copy it
writes from the row holds such an image narrowed: 2^53+1 as 2^53, `1000.5` as
`1000`, `NaN` and the infinities as 1970-01-01T00:00:00Z, and a number past
int64 as absent. Once flushed, one row can therefore fail on the OLTP route
and answer a different instant on the federated one. While the row is
unflushed, the federated hot leg reads it through the OLTP reader, so a
federated page that holds it fails until it is flushed or repaired. Before
`#857` made that hot leg the default, the `attach` hot leg read the unflushed
row narrowed too. The census is the only guard for those tiers, so clear it
before relying on either route.

Inspect the rows:

```sql
SELECT schema_id, row_id, attr_id, array_indices, value_numeric
FROM eav_data_dev
WHERE schema_id = 100 AND attr_id = 1 AND value_numeric IS NOT NULL
  AND (value_numeric <> trunc(value_numeric) OR abs(value_numeric) > 9007199254740992)
LIMIT 50;
```

Then decide per attribute:

- **The value is not a real instant.** Every date past ±2^53 lies after
  year 287396 or before year -283457, and a fraction was never a
  millisecond. Rewrite the value through the API with an update that names
  the attribute, nested (`{"visit":{"endAt":…}}`) or as its literal dotted
  key (`{"visit.endAt":…}`), under any `required_policy`. An update never
  decodes a stored value its written row discards, so it repairs every image
  the census reports and keeps the attributes it does not name. An update
  replaces a list as a whole, so repair a list item by sending the whole
  list. An API write stamps `change_log`, so the next flush re-exports the
  entity and the federated tiers follow. Rows whose image is inside the range
  (for example `9007199254740992` itself) are readable and need no change.
- **The magnitude is intended** (a scalar attribute only; `list` never
  binds). A `bigint` holds only a whole number inside int64, so only such an
  image can be an intended instant. `::bigint` rounds a fraction (`1000.5`
  becomes `1001`) and fails on `NaN`, an infinity and a number past int64.
  While the attribute is still unbound, rewrite those rows as in the
  previous item. Then bind the attribute to a `bigint_*` column with the
  `unix_ms` encoding, which keeps the full int64 range exactly. Before the
  new binding goes live, move every row of the attribute into
  `entity_main`, not only the reported ones. Stop writes to the schema
  first, because a write between the move and the new binding lands in
  `eav_data` again.

  This query lists the rows the move cannot carry exactly. Besides an image
  that is not a whole int64, it lists a value in `value_text` (a
  [storage-column mismatch](#storage-column-mismatches)), a list item, and a
  row with no `entity_main` row, which need a decision per row. It must
  return no rows:

  ```sql
  SELECT e.row_id, e.array_indices, e.value_text, e.value_numeric
  FROM eav_data_dev AS e
  WHERE e.schema_id = 100 AND e.attr_id = 1
    AND NOT (e.array_indices = '' AND e.value_text IS NULL
             AND e.value_numeric IS NOT NULL
             AND e.value_numeric = trunc(e.value_numeric)
             AND e.value_numeric >= -9223372036854775808
             AND e.value_numeric < 9223372036854775808
             AND EXISTS (SELECT 1 FROM entity_main_dev AS m
                          WHERE m.ltbase_schema_id = e.schema_id
                            AND m.ltbase_row_id = e.row_id));
  ```

  The move copies exactly the rows that query leaves out, so no cast rounds
  or fails: on the `NUMERIC` column a whole image keeps its digits. It then
  deletes every row of the attribute and raises if that removed a row the
  copy did not carry. The raise rolls back both statements, so even outside
  a transaction the move never stops halfway or loses a row:

  ```sql
  DO $$
  DECLARE copied bigint; removed bigint;
  BEGIN
    UPDATE entity_main_dev AS m
       SET bigint_01 = e.value_numeric::bigint
      FROM eav_data_dev AS e
     WHERE e.schema_id = m.ltbase_schema_id AND e.row_id = m.ltbase_row_id
       AND e.schema_id = 100 AND e.attr_id = 1 AND e.array_indices = ''
       AND e.value_text IS NULL
       AND e.value_numeric = trunc(e.value_numeric)
       AND e.value_numeric >= -9223372036854775808
       AND e.value_numeric < 9223372036854775808;
    GET DIAGNOSTICS copied = ROW_COUNT;
    DELETE FROM eav_data_dev WHERE schema_id = 100 AND attr_id = 1;
    GET DIAGNOSTICS removed = ROW_COUNT;
    IF copied <> removed THEN
      RAISE EXCEPTION 'moved % of the % eav_data rows of attr_id 1; nothing was changed', copied, removed;
    END IF;
  END $$;
  ```

  A bound attribute has no `eav_data` rows, so the census no longer reports
  it. The HTTP API renders an instant outside years 0000 to 9999 as an
  epoch-millisecond string (`#591`).

After the repair, re-run the validator. As with the other SQL repairs, a
direct rewrite does not stamp `change_log`: a flushed row keeps its last
exported image on the warm/cold tiers until its next write re-flushes it.

### rfc3339 images with a UTC offset (`#756`)

A `date`/`datetime` bound to a text column with the `rfc3339` encoding (named
`iso8601` before `#842`) is written through the API only as a UTC image
(`2024-01-02T03:04:06.000Z`). A row
written another way can hold an RFC3339 image with a numeric offset, such
as `2024-01-02T11:04:06+08:00`. The OLTP read always applied the offset.
Before `#756` the DuckDB tiers dropped it and read that image as
`11:04:06Z`, so a `GET` and a federated read of the row named instants
8 hours apart, and federated filters and sorts followed the wrong one. The
CDC export now applies the offset, and the federated hot leg reads through
the OLTP reader, which always did.

**Parquet copies exported before the upgrade keep the old instant.**
Compaction carries a copy's value over unchanged, so a flushed row reads
its wall clock as UTC on the warm/cold tiers until its next write
re-exports it. Since `#842` the validator reports each of these rows as
an rfc3339 image that is not canonical, with its repair kind (see the
Go validator above). The query below lists them per bound column without
the validator:

```sql
-- one query per rfc3339-bound column; text_02 stands for the bound column
SELECT ltbase_row_id, text_02,
       NOT (text_02 ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,3})?[+-][0-9]{2}:[0-9]{2}$'
            AND left(text_02, 10) NOT IN ('0000-01-01', '0000-01-02',
                                          '9999-12-30', '9999-12-31')) AS check_by_hand
  FROM entity_main
 WHERE ltbase_schema_id = <schema id> AND text_02 ~ '[+-][0-9]{2}:[0-9]{2}$';
```

`check_by_hand` is false only for an image of exactly the shape
`YYYY-MM-DDThh:mm:ss±hh:mm` or `YYYY-MM-DDThh:mm:ss.s±hh:mm` with one to three
fractional digits, dated on none of the first two or last two days of years
0000 to 9999. If the read parses such an image, it names a millisecond, and
its offset (at most 25 hours, see below) cannot carry it out of
those years, so the API can store that instant. Rewrite each of these rows
with an update that names the attribute, giving that instant. The write
funnel stores its UTC image and stamps `change_log`, so the next flush
replaces the old copy. A direct SQL rewrite does not stamp `change_log` and
leaves the old copy in place. The query also lists images the read refuses,
such as an offset of `+25:00` or a day that does not exist. Every `GET` of
such a row fails, and they are the baseline-schema census's findings
(`docs/schema-evolution.md`), not this repair's.

Since `#842` the API stores a fraction of up to three digits, such as
`2024-01-02T03:04:05.250+08:00`, at the instant it names. It cannot store an
image whose instant lies outside years 0000 to 9999:

- an offset that carries the instant out of those years, such as
  `9999-12-31T23:30:00-01:00` (`10000-01-01T00:30:00Z`): the write funnel
  refuses the instant with `… which keeps years 0000 to 9999`. The read
  accepts an offset of up to 25 hours (`±24:60`), so an image one day
  further inside the years can cross too: `9999-12-30T23:30:00-24:60` is also
  `10000-01-01T00:30:00Z`, and `0000-01-02T00:30:00+24:60` falls in year -1.

`check_by_hand` flags these, and every image whose spelling differs from
that shape at all. It is a superset: a fraction in the comma spelling the read
also accepts (`2024-01-02T03:04:05,250+08:00`), a one-digit hour (`T3:04:05`)
or a boundary-day image whose instant stays in range can be stored, so check
each flagged row's instant (a `GET` returns it). A fraction finer than a
millisecond (`.0000009`) can be stored too, but normalization floors it away,
so the rewrite moves the instant to the millisecond below. No
mechanical repair keeps the values the API cannot store. Writing a rounded or
clamped instant changes the stored value, so it is a per-row decision that
Forma does not make for you. Until such a row is written again, its warm and
cold copy keeps the old instant. A non-canonical image is outside the query
contract (`docs/rfc3339-storage-contract.md`, `#763`), so a re-export that
keeps it in PostgreSQL does not repair the row.

### bool_text images the read refuses (`#404`, `#857`)

A `bool` bound to a text column with the `bool_text` encoding stores `"1"`
or `"0"`, and NULL when the bool is unset. The write funnel writes nothing
else, so any other image (`"true"`, `"t"`, `""`, `" 1"`, `"01"`) was written
around it, by direct SQL for example. Since `#404` the OLTP read refuses such an image as
a storage consistency error that names the column, so every `GET` of its row
fails. Every update of the row fails too, including one that names the
attribute: an update parses each bound column of the row it merges into
before it replaces any value. The CDC export reads the image as `false`
(`<column> = '1'`), and so did the `attach` hot leg, so before `#857`
federated queries answered the row with `false` and never failed on it.

The `pgx` hot leg, the default since `#857` and the only one since `#858`,
reads an unflushed row through the OLTP reader. A federated page that holds
such a row while it is unflushed therefore fails. After its flush the row
reads `false` on the warm and cold tiers, so the same query fails or answers
depending on whether the row has been flushed since its last write.

**Detect.** The validator reads the bound column of `--entity-main-table`
for every `bool_text` attribute and reports each row whose image is not
NULL, `"1"` or `"0"`. Only the schemas that bind the column as `bool_text`
are read, so the same column under another schema's text attribute is never
reported. Each line is a failure and names the schema, the attribute, the
row, the column and the stored image, with `last_flushed_at` when the row
has been exported:

```text
- bool_text images the OLTP read refuses in entity_main_dev: schema=visit schema_id=100 attr_id=1 attribute=active declared=bool row_id=5d2e… column=text_01 value="true" last_flushed_at=1731556800000 (bool_text holds "1", "0" or NULL)
```

The query below lists the same rows for one attribute without the validator:

```sql
-- text_01 stands for the bound column, 100 for the schema id
SELECT ltbase_row_id, text_01
  FROM entity_main_dev
 WHERE ltbase_schema_id = 100 AND text_01 IS NOT NULL AND text_01 NOT IN ('1', '0');
```

**Repair.** The API cannot repair such a row, because every update of it
fails, so rewrite the column with SQL. Choose the value per row: the image
says what was meant (`"true"` most likely meant true), but the federated
route has been answering `false` for it, and NULL unsets the bool.

```sql
UPDATE entity_main_dev
   SET text_01 = '1'   -- or '0', or NULL
 WHERE ltbase_schema_id = 100 AND ltbase_row_id = '<row id>';
```

A direct rewrite does not stamp `change_log`. A row reported with
`last_flushed_at` keeps its exported `false` on the warm and cold tiers
until its next write re-flushes it. Once the column is repaired the row
reads again, so an API update naming the attribute with the value you chose
stamps `change_log`, and the next `cdc-flush` re-exports the row. Re-run
the validator afterwards; it reports nothing for a repaired row.

### Registered schema with no `<schema>.json` (`#314`)

Symptom: the server refuses to start with `failed to build the schema guards
over <SCHEMA_DIR>: failed to build schema validator: failed to load schema
"<name>" for validation: schema data not found: <name>`. When
`Entity.SchemaDirectory` is unset the leading clause reads `failed to build the
schema guards (Entity.SchemaDirectory is unset)` instead; everything after it is
the same.

The file registry deliberately tolerates a schema whose `<name>_attributes.json`
exists while `<name>.json` does not — it registers the attribute cache and
records no JSON Schema. Such a deployment runs fine on earlier releases. Since
`#314` the validator resolves **every** name `schema_registry` lists, so that
shape now aborts startup.

Preflight, and it is the whole check: **every schema name registered in
`schema_registry` has a resolvable `<name>.json` in `SCHEMA_DIR`.**

```sql
SELECT schema_name FROM schema_registry ORDER BY schema_name;
```

Compare that list against `ls $SCHEMA_DIR/*.json`. No database column carries the
schema document — `schema_registry` holds only `schema_id` and `schema_name` —
so the repair is always on disk: add the missing `<name>.json`, or, if the
schema is dead, retire it with `forma-tools drop-schema --schema-name <name>`
(#896). Do not delete only the `schema_registry` row: the schema's publication
record, its ledger and its rows stay behind, and the next `init-db` that
registers the same id refuses to inherit that record. `drop-schema` deletes the
registry row and the ledger and moves the record to `DROPPED` in one
transaction, then purges the rows; stop every process that loaded the schema
first.

The same check covers an unparseable document and a `$ref` that points outside
`SCHEMA_DIR`; both fail startup with the offending schema named.

### Create payloads violating their JSON Schema (`#314`)

`enum`, `pattern`, `type`, `minimum`/`maximum` and the schema's own `required`
are now enforced on create, in addition to the metadata's `required_policy`.
`format` is **not** enforced. Updates only log violations unless
`VALIDATE_UPDATES_STRICT=true`. Full contract, including the shipped-schema
behaviour changes and the remaining gaps, is in
[`error-handling.md`](./error-handling.md#json-schema-enforcement-on-write).

## Suggested SQL Fix Workflow

Inspect a bad attribute:

```sql
SELECT schema_id, row_id, attr_id, array_indices, value_text, value_numeric
FROM eav_data_dev
WHERE schema_id = 100 AND attr_id = 99
LIMIT 50;
```

Delete orphaned rows if you have confirmed they are invalid:

```sql
DELETE FROM eav_data_dev
WHERE schema_id = 100 AND attr_id = 99;
```

**This statement is only for case (i)** — an `attr_id` no schema generation ever
defined. It must **not** be run against rows preserved by attribute removal
(`#294`); those are the expected state, and deleting them permanently forfeits
the restore-on-re-add path. See
[Unknown attribute IDs in EAV](#unknown-attribute-ids-in-eav) before running it.

Inspect value-column mismatches:

```sql
SELECT schema_id, row_id, attr_id, array_indices, value_text, value_numeric
FROM eav_data_dev
WHERE schema_id = 100 AND attr_id = 2 AND value_text IS NOT NULL
LIMIT 50;
```

## Deployment Checklist

- database backup taken
- `scripts/validate_schema_consistency.sql` returns no duplicate schema IDs
- `make validate-schema-consistency` returns success. Deployments whose schemas
  have had attributes **retired** will see those rows listed in the
  informational block — expected `#294` tolerate-and-preserve state, not a
  deployment blocker, and not part of the exit code (`#341`). With the shipped
  ledgers this covers `attr_id` 25 on `visit` and `attr_id` 29 on `visit_full`.
  A remaining `unknown attribute IDs` **failure** means one of three things: rows
  that were never legitimate (delete them), an attribute retired before `#342`
  whose ledger entry is missing (rebuild the entry), or metadata lost by accident
  for an attribute that is still legitimate (restore the metadata — do **not**
  touch the rows). Resolve it with
  [Unknown attribute IDs in EAV](#unknown-attribute-ids-in-eav) — do not wave it
  through.
- every schema name in `schema_registry` has a resolvable `<name>.json` in `SCHEMA_DIR` (`#314` startup check)
- no active attribute reuses a `retired` attributeID, main-column binding, or folded parquet column (`#342` startup check)
- every active `column_binding.col_name` is a column `entity_main` has (`#557` startup check)
- the new release's `apply-schema -dry-run` reports no attribute sharing a
  main column with another (`#741` startup check); retire every sharer before
  deploying, as described in
  [Main-column ownership in the generation ledger](#main-column-ownership-in-the-generation-ledger-741)
- no EAV `smallint`/`integer` value outside its declared type is reported
  (`#501`, `#729`): the upgraded server refuses to read such rows; rewrite
  each one through the API, naming the attribute, then run `cdc-flush`. Pass
  `--width-export-cutover` set to the time the `#384` build's `cdc-flush`
  first ran to see which rows also have a stale parquet copy
- no bigint EAV value outside ±2^53 is reported (`#501`, `#612`, `#590`):
  rewrite each one through the API, naming the attribute, before an unrelated
  update is refused over it
- no bigint value in a `double_*` column outside ±2^53 or non-integral is
  reported (`#590`, `#618`): the validator names the row and the column of
  each `bigint` bound to a `double_*` column; rewrite each one through the
  API, naming the attribute, as described in
  [EAV integer values past their declared width](#eav-integer-values-past-their-declared-width-501)
- no `smallint`/`integer` value in a wider bound column outside its declared
  type is reported (`#708`): the upgraded server refuses to read such rows on
  the OLTP route, and an unrelated update over one fails; rewrite each one
  through the API, naming the attribute
- no attribute's `valueType` changed since the last deploy, unless D2 allows
  that change from its types alone, such as `smallint → integer` (`#710`; see
  [Schema Evolution and Declared Types](./schema-evolution.md#d2-schema-type-evolution-fails-closed-710))
- no unbound `date`/`datetime` image past ±2^53 or off a whole number is
  reported (`#592`): rewrite each one through the API, naming the attribute.
  The upgraded server refuses to read such rows on the OLTP route, and the
  federated tiers read them narrowed until `#621`; see
  [Date images the read path refuses](#date-images-the-read-path-refuses-592)
- no `bool_text` image other than `"1"`, `"0"` or NULL is reported
  (`#404`, `#857`): every read and every update of such a row fails, so
  rewrite the column with SQL, as described in
  [bool_text images the read refuses](#bool_text-images-the-read-refuses-404-857)
- before deploying the release that makes the `pgx` hot leg the default
  (`#857`), the four classes above (`#501`/`#729`, `#590`/`#618`, `#708`,
  `#592`), the rfc3339 images of `#842` and the `bool_text` images are clear,
  with the validator built from that release (an older build does not read
  `bool_text` columns). That transport reads an unflushed row through the
  OLTP reader, so a row the OLTP read refuses now fails every federated page
  that holds it while it is hot, where the `attach` transport read it the
  export's way. Since `#858` there is no `attach` transport to roll back
  to: a configuration that still selects it (`DUCKDB_HOT_LEG_TRANSPORT=attach`
  for `cmd/server`) fails at startup, so repair what the census reports
  before upgrading
- hardened release deployed
- validator re-run after deploy
- smoke CRUD tests pass against existing schemas

## Rollback

If deploy fails because of newly enforced checks:

1. restore the previous server binary or image
2. keep the database unchanged unless you already applied manual cleanup SQL
3. fix the reported metadata or EAV inconsistencies — this never includes
   deleting EAV rows the validator reports in the informational block. Those are
   `#294`-preserved rows; deleting them is irreversible. See
   [Unknown attribute IDs in EAV](#unknown-attribute-ids-in-eav).
4. re-run the validator
5. retry the upgrade

**Rolling back past `#342`.** Binaries older than `#342` do not know the
`retired` key: they parse the entry as an ordinary attribute and load it
**active**. Rolling the server back against retired-marked attributes files
therefore makes those attributes — and the values `#294` preserved under
them — visible again, and drops the reuse guard entirely. If you must roll back
that far, either accept the re-exposure or revert the attributes files to their
pre-`#342` state alongside the binary.

**Rolling back past `#708`.** An older binary converts a `smallint`/`integer`
image outside the declared type in a wider bound column instead of refusing
it, and an unrelated update writes the converted value back over the stored
one. Repair the rows the validator reports before rolling back, or accept that
an update can overwrite them.

**Rolling deploys and rollbacks across `#623`.** A binary older than `#623`
loses one record shape a newer binary writes. When a schema has array ancestry
(the file registry derives it, as for the shipped `lead` and `log`; see
[The update merge and the written row](./error-handling.md#the-update-merge-and-the-written-row-590-review)),
the empty-list marker of a list inside an array of objects carries its
element's array indices: `{"items":[{"sku":"a"},{"tags":[]}]}` stores the
marker of `items.tags` at `"1"`. An older binary skips a value-less record
with indices, so its reads answer that element without `tags`. Any update it
runs on the row, even of an unrelated attribute, writes the row back without
the marker and deletes it. A newer binary cannot guard against this, since the
older process does the deleting. No shipped schema declares a list inside an
array of objects, so only a custom schema that does is exposed. For such a
schema:

- In a rolling deploy, stop every older process before a newer one accepts
  writes for the schema. Otherwise an `[]` written inside an array of objects
  during the overlap can be deleted by the older processes.
- Rolling back after a newer binary has written such an `[]` loses it the same
  way: reads answer the element without the list, and the next update of the
  row deletes the marker. Rolling forward again does not restore a deleted
  marker.
- The CDC flush (`forma-tools cdc-flush`) is a separate binary from the
  server. An older one exports such a marker as a list holding one `null`
  rather than `[]`, so upgrade it alongside the server.

The validator is safe to run repeatedly and is intended to be part of your pre-upgrade checklist.
