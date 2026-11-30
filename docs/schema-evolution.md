# Schema Evolution and Declared Types

This page records the owner's decisions on what a declared `valueType` means
for stored data, and what Forma does when a declaration changes. It is the
canonical record for D1 (#708), D2 (#710) and the lossless EAV-to-bound
promotion (#742). Other pages link here rather than repeating it.

Every statement below is marked as one of:

- **Policy:** owner-approved architecture. It holds whether or not the code
  enforces it yet.
- **Implemented:** what the code does, with the test that pins it.
- **Not implemented:** policy the code does not enforce yet, with the issue
  that owns it.
- **Future:** a capability outside both decisions.

The principle behind both decisions: **a declared type is an integrity
constraint on stored data, not a hint for a best-effort conversion at query
time.** Protecting stored data from silent change takes priority over
answering every query.

## D1: Invalid legacy integer images on OLTP reads (#708)

Decided 2026-10-24.

### Context

A `smallint` or `integer` may be bound to a main column wider than its declared
type:

| declared | wider columns it can be bound to |
|---|---|
| `integer` | `bigint_*`, `double_*` |
| `smallint` | `integer_*`, `bigint_*`, `double_*` |

The write funnel judges the declared type before the column
(`transform.checkStorageFit`, #459), so it writes only a whole number inside the
declared range. Anything else in such a column is history: written before the
funnel, or by direct SQL.

Before #708 the OLTP read converted such an image with Go's `int32()` /
`int16()`, so `1001.5` read as `1001` and `4294967296` as some other integer.
Go leaves an out-of-range float conversion to the platform: it was
`-2147483648` on amd64, where every measurement on this page was taken. An
update that did not name the attribute merged the converted value into the
document it wrote, the funnel admitted it, and the column was overwritten. The
stored value changed without anyone naming the attribute.

### Decision

**Policy.** The OLTP read refuses an image the declared type cannot hold: a
fraction, a value outside the declared range, NaN, or an infinity. The refusal
is a read-path consistency error, which is operator-visible and never a 4xx
(see [Error Handling](./error-handling.md)). The read never wraps, truncates,
rounds, or drops the value, and never answers it as an absent attribute.
Anything on the OLTP route that decodes the row fails the same way: a GET, a
query page holding the row, and relation enrichment that reads it as a parent.

**Implemented** (`transform.checkIntegerImage`). The error names the schema
id, the row, the attribute, the bound column, the declared type and the stored
image:

```text
convert attribute 'qty': record schema=708 row=0b5f2e84-… attrID=2: stored integer image 4294967296
in bound column bigint_01 does not fit declared type integer (expected a whole number in
[-2147483648, 2147483647]); rewrite the attribute to repair the row (#708)
```

A `bigint_*` image is judged on its exact int64. An `integer_*` image (a
`smallint`'s) and a `double_*` image are judged on their float64, against
bounds that are float64 integers. Every comparison is exact,
so the declared type's own bounds are never refused
(`TestReadKeepsBoundIntegerImageInsideDeclaredType`).

### Unrelated updates and repairs

An update that does not name the attribute decodes its stored value to carry it
into the write, so over an invalid image it fails with the read's error. It
writes nothing, so the image stays exactly as stored
(`TestUnrelatedUpdateOverBoundIntegerImageFails`; on PostgreSQL,
`TestBoundIntegerWideColumnCensusReadAndRepair`).

An update that names the attribute repairs the row. The merge discards a stored
value its written row replaces without decoding it ([the update merge and the
written row](./error-handling.md#the-update-merge-and-the-written-row-590-review)),
so the update succeeds whatever the image, and keeps the attributes it does not
name. For example, with `cnt` holding `1001.5`:

```bash
curl -X PUT http://localhost:8080/api/v1/e2e_simple/<row_id> \
  -H 'Content-Type: application/json' -d '{"cnt": 1001}'
```

Choosing the repaired value (`1001`, `1002`, or something else) is the
operator's decision. Forma does not pick one.

### Census

**Implemented.** `validate-schema-consistency` reports every such row, with the
column, as a failure. A re-flush reads the column the same way, so the row is
never requeued:

```text
- smallint/integer values in wider bound columns outside the declared range or non-integral, which the OLTP read refuses,
  in entity_main_dev: schema=e2e_simple schema_id=20 attr_id=3 attribute=cnt declared=integer row_id=… column=double_02 value=1001.5
```

See [Schema Consistency Migration Guide](./schema-consistency-migration.md#eav-integer-values-past-their-declared-width-501)
for the flags and the repair procedure.

### Relationship to #590, #627 and #621

- **#590** is the precedent. A `bigint` image in `eav_data` or a `double_*`
  column that names no int64 is refused the same way. D1 applies the same rule
  to `smallint` and `integer`.
- **#627** made the federated legs read such a column at the declared type
  through `TRY_CAST(<column> AS <declared>)`, the way the CDC export does. D1
  does not change that.
- **#621** is a proposed row-scoped invalid-image representation that both
  routes could share. D1 does not implement it.

### Transitional difference between routes

**Policy, accepted by the owner as transitional:** for the same invalid image,
the routes answer differently until #621 or a later decision unifies them.

| stored image (`integer` in `double_*`) | OLTP route | federated route |
|---|---|---|
| `1001.5` | consistency error | `1002` (rounded half to even) |
| `4294967296` | consistency error | absent |
| `NaN`, `±Infinity` | consistency error | absent |
| any whole number in range | the value | the value |

Valid data reads the same on every route. The federated reading never justifies
an OLTP conversion. The census is the guard: it reads `entity_main`, which
holds the current version of every row, whether or not that row has been
flushed to parquet yet.

### EAV-only integers (#729)

Decided 2026-10-27: the owner chose option A of
[the #729 question](https://github.com/Lychee-Technology/forma/issues/729#issuecomment-6450800554).

Until then an EAV-only `smallint`/`integer` kept #384's conversion on the
OLTP read, and the unrelated-update write-back above happened there too,
measured on PostgreSQL: `value_numeric` `4294967296` became `-2147483648` (on
amd64), and `1001.5` became `1001`.

**Policy.** D1 holds `eav_data` to the declared type too: an EAV-only
`smallint` or `integer` and every element of a list of either. The refusal,
the update behavior and the repair are the ones above. An `eav_data` record a
column-bound attribute kept from before its promotion is no longer decoded as
the attribute's value (#742): the column alone is. Such a record is still
held to the declared type where it matters, since `apply-promotion` and
`repair-retained` move it into the column only when the EAV-only read admits
it ([EAV-to-bound promotion](#eav-to-bound-promotion-742)).

A `smallint`/`integer` alias of a system column is judged like any other
image, and admission keeps the only one that could fail out (#745). An alias of
`ltbase_created_at`, `ltbase_updated_at` or `ltbase_deleted_at` reads the
store's epoch millis, past either range, and no write can repair it: no write
reaches the column and an update cannot name the alias (#674). Registration,
every runtime load and the guard over a caller's own `forma.SchemaRegistry`
therefore refuse such a binding (`schemameta.ValidateColumnBinding`). Under
`DEC-PREPROD-COMPAT` (no-legacy-by-default) an already-admitted one is not
grandfathered: redeclare the attribute `bigint` or `numeric`, a widening this
section allows under the same binding, and apply it. `ltbase_schema_id` holds
a smallint, so both widths still bind it. Should such an alias reach the
decode through metadata no admission saw, the read refuses it with the
redeclaration as its remedy rather than answer the wrapped value it used to
(`TestCheckIntegerImageJudgesSystemColumnAliases`).

**Implemented** (`transform.checkIntegerImage`). The error names
`value_numeric` in place of a column:

```text
convert attribute 'qty': record schema=729 row=0b5f2e84-… attrID=2: stored integer image 4294967296
in value_numeric does not fit declared type integer (expected a whole number in
[-2147483648, 2147483647]); rewrite the attribute to repair the row (#729)
```

The image is judged on the exact NUMERIC text Postgres sends, never on its
float64: `1001.0000000000000001` is `1001` as a float64 and is refused, and
`2147483647.000` is a whole number in range and reads as `2147483647`
(`TestCheckIntegerImageJudgesTheToken`). Every update surface carries the
stored value through the same merge and decode, so an update, an atomic batch,
and `UpdateWhere` and upserts (which update through the same merge) fail whole
over the row, and a best-effort batch fails that item as an internal error.
Naming a list attribute replaces every element, so it repairs an invalid
element (`TestUnrelatedUpdateOverEAVIntegerImageFails`,
`TestUpdateNamingEAVIntegerImageRepairsIt`; on PostgreSQL,
`TestEAVIntegerImageReadRefusalAndRepair` checks `value_numeric`, the row
version and `change_log` after the failed update, and
`TestEAVIntegerRetainedRecordRefusalAndRepair` covers a kept record).

The federated route reads an EAV-only value at its storage width, DOUBLE
(#384), and decodes it with the same check, so it refuses the row too, unlike
a bound column's `TRY_CAST` legs in the table above. An unflushed row reads
through the OLTP reader itself, since the hot leg moved to pgx (#858). Two
gaps remain on the parquet tiers, both #621's: the CDC export stages the
NUMERIC as DOUBLE, so a fraction a float64 cannot keep reads as the whole
number; and a NaN or an infinity breaks the attributes JSON, failing the query
without naming the row.

The census reports these rows as failures, never as stale exports a re-flush
repairs; see
[the migration guide](./schema-consistency-migration.md#eav-integer-values-past-their-declared-width-501).
On a deployment with a generation ledger (#733), `baseline-schema` already
refused them before recording the baseline, so they come from direct SQL
after it.

## D2: Schema type evolution fails closed (#710)

Decided 2026-10-24, amended 2026-10-25 ([amendment](https://github.com/Lychee-Technology/forma/issues/710#issuecomment-6406151727)).
**Implemented** in two phases. Phase 1 (#732) is a mitigation on the read:
`generate-attributes` no longer changes an existing attribute's type, and a
federated read refuses live parquet that the current declaration cannot read
losslessly. Phase 2 (#733) enforces the decision up front: a ledger records
each schema's declarations as generations, `apply-schema` records an edit only
when the type rules allow it, and every data-plane process refuses to start on
a declaration that is not the active generation. The sections below separate
the policy from what the code does.

### Context

Before #733, a declaration was active wherever a process loaded `SCHEMA_DIR`:
the server, the Lambda entrypoint, `cdc-flush`, `cdc-init` and the validator
each load it on their own. When an attribute's `valueType` changed, the next
process to start simply used the new type, and nothing compared it with the
old one. The compactor loads no declaration: it merges parquet objects by
column name and reads no Postgres.

The data written under the old type stays where it is. Postgres keeps the stored
values, and parquet keeps the exported column at the old DuckDB type. The
federated scan unifies the files with `union_by_name=true` and casts the
unified column to the new declared type (`sqlgen.duckDBAttrCast`).

Measured on the production e2e harness (PostgreSQL and DuckDB). Rows were
written and flushed under the first declaration, the schema was redeclared
(`Env.EvolveSchema`, which models a restart under a new directory), and one more
row was written and flushed under the second:

| redeclaration | old values | federated read after |
|---|---|---|
| `numeric → bigint`, `double_01` | `1e30`, `1000.5`, `5` | the read fails: `Conversion Error: Type DOUBLE with value 1e+30 can't be cast … INT64` |
| `numeric → bigint`, EAV-only | `1e30`, `1000.5`, `5` | the read fails, same error |
| `numeric → integer`, `double_01` | `1e10`, `1000.5`, `5` | the read fails: `… 10000000000.0 … INT32` |
| `numeric → bigint`, `double_01` | `1000.5`, `1001.5`, `5` | succeeds silently: `1000.5` reads `1000`, `1001.5` reads `1002`, and `ratio equals 1001` matches nothing |
| `numeric → integer`, EAV-only | `1e10`, `1000.5`, `5` | succeeds silently: `1e10` decodes to `-2147483648` (amd64), and `ratio equals 1000` matches nothing although a row decodes to `1000` |

The error comes from the strict cast to the declared type in the query's final
projection (`buildOuterSelect`), which DuckDB evaluates on every row the
query's filter keeps, before the page is cut. A query therefore fails whenever
its filter keeps an incompatible row, even when that row would fall outside the
returned page; every unfiltered list does. A query whose filter excludes every
incompatible row still answers.

So the change either fails every federated query that reaches an incompatible
value, or silently changes values. Which one happens depends on the data, not
on the change.

These measurements predate #732. Since then the first four rows fail every
federated read with a `parquet_type_incompatible` refusal that names the
object, and none of them is read silently. The last row is unchanged: an
EAV-only `integer` exports the same DOUBLE column as `numeric`, so the parquet
footer carries no trace of the change (see the limits below).

### Decision

**Policy.**

1. Whether a type change is allowed depends only on the old and new types and
   the storage the attribute is bound to, **never on the stored values**:

   | change | outcome |
   |---|---|
   | narrowing: `numeric → bigint`/`integer`/`smallint`, `bigint → integer`/`smallint`, `integer → smallint` | refused, even when every stored value fits; use a migration (#730) |
   | another family: text ↔ number, `bigint → date`, bool ↔ anything | refused |
   | `smallint → integer → bigint` | allowed |
   | `smallint`/`integer → numeric` | allowed; exact in every storage |
   | `bigint → numeric`, `double_*` column or EAV-only | allowed; exact, since that storage holds only ±2^53 (#590) |
   | `bigint → numeric`, `bigint_*` column | allowed with a warning: a value beyond ±2^53 reads rounded to its float64 on every route |

2. Implicit evolution is lossless. Rounding, truncation, clamping, and
   substituting NULL are not implicitly approved. They require an explicit,
   operator-authorized migration (#730). The one exception is `bigint →
   numeric` in a `bigint_*` column, accepted with the warning above.
3. A refused change leaves the previous declaration active and its data
   unmodified, and nothing partially activates. The refusal names the schema,
   the attribute, the old and new types, and the remediation.
4. Changes that do not alter an existing attribute's type keep working. These
   are the #189 evolutions: adding and removing attributes, renaming them (as a
   remove plus an add), and promoting an EAV-only attribute to a bound column
   under the same type. The promotion is the one of them that moves stored
   values, so it is recorded only after a backfill
   ([EAV-to-bound promotion](#eav-to-bound-promotion-742), #742).

The first version of D2 (2026-10-24) let a narrowing activate when the stored
data happened to fit, such as `numeric → bigint` over only whole values. That
proof holds only at one moment: an old-generation process can write `1000.5`
after it. Guaranteeing it needed a writer fence across every process, and on
Aurora DSQL a read does not make two transactions conflict, so a writer that
checks the generation inside its transaction can still commit after
activation. With every allowed change decided by type alone, an old writer's
values stay valid under the new type, and no fence against old writers is
needed.

Old readers and exporters are a separate matter. An old process's OLTP route
fails closed on a value the new type allows and its own does not: a
`smallint`/`integer` image by D1, bound (#708) or EAV-only (#729), and a
`bigint` image that names no int64 by #590. An unrelated update through it
fails the same way and writes nothing
(`TestApplyAllowsEAVOnlyWideningAndAnOldProcessFailsClosed`).

A process from before #729 does not refuse an EAV-only image: it converts
`40000` under `smallint` to `-25536` and `1001.5` under `integer` to `1001`,
and an unrelated update through it writes that back. Until #729, apply
refused the EAV-only widenings for that reason. They are allowed now because
no deployment can run such a writer beside the ledger. The
[upgrade](#upgrading-an-existing-deployment) stops every writer of a release
from before the ledger (#733) for good. The only build with the ledger
and without #729's refusal is `main` at `7b75a9d`, the merge of #733, which
#729's merge followed; no tagged release has it. A deployment running that build replaces every writer
with a later one before it applies an EAV-only widening. Two other paths of an
old process convert a bound column's value instead:

- **Its federated reads** read a bound column at its own declared type
  through `TRY_CAST`, as D1's table of route differences shows (`1001.5` as
  `1002`). An EAV-only value reaches them at storage width, DOUBLE, so the
  same check refuses the row as on the OLTP route, with
  [#621's two gaps](#eav-only-integers-729): a fraction a float64 cannot keep
  reads as the whole number, and a NaN or an infinity fails the query without
  naming the row. Either way nothing is stored, and the answer is right again
  once the process restarts on the new `SCHEMA_DIR`.
- **A CDC run that started before the apply** (`cdc-flush`, `cdc-init`)
  resolves its attribute metadata once per run, exports each bound column
  through `TRY_CAST` at its own declared type (`castMainValue`), and marks the
  rows flushed. With `qty` changed from `smallint` to `numeric` in
  `double_01`, a new writer's `1001.5` is exported as SMALLINT `1002`, and
  `40000` as NULL. The new declaration reads a SMALLINT column as lossless, so
  the federated route serves the converted value while that object is live,
  and Postgres keeps `1001.5`. The start-up check in [Generations](#generations)
  does not stop a run already in progress. Before Protocol V2 moved the check
  ahead of staging, the production harness reproduced this path end to end:
  the `_tmp` object a stopped run stranded held `1002`. An
  EAV-only `smallint`/`integer` exports at storage width, DOUBLE
  (`castEAVValue`), so such a run converts nothing.

**Implemented (#733):** no value a CDC run read after an apply becomes
publishable. After each object's export to its local scratch file and before
it is staged under its write-once key, `cdc-flush` and `cdc-init` read the
active generation again. If it differs from the generation the run started
under, the run stops with an error before that object is staged, before any
manifest generation is published and before any mark (#896). Its rows stay
dirty for a run on the new declaration. Objects staged earlier passed the same
read, so they hold only values written before the apply, which the new type
admits. Any new generation
stops a run, including one that only adds an attribute. Each run also checks
the active generation at its start, so a long-lived process (the CDC runner, a
warm Lambda) does not begin a run on a superseded declaration. Pinned by
`TestCDCFlushStopsABatchExportedAcrossAnApply` and
`TestCDCInitStopsABatchExportedAcrossAnApply`. Under Protocol V2 the stopped
export itself stages nothing (its local scratch file is removed before upload);
any earlier object in a multi-object batch that passed the check and was staged
before the abort is an unlisted staging object that `manifest-reconcile --gc`
collects once it is below the horizon (#891), and nothing re-adopts it.

Two placements are not enough:

- **At batch selection.** DuckDB reads the rows over its own connection after
  the batch is selected, so a write can land in between. The exact-version
  mark leaves that row dirty. But when the write's `changed_at` does not
  exceed the batch's snapshot bound, for example from a writer whose clock is
  behind, the export holds its converted value at the new version. The correct
  copy a later run exports has the same `(row_id, ver_ts)`, and the federated
  dedup cannot order the two. A read at selection as well only saves a wasted
  export.
- **Before the publication only.** An object a stopped run staged under a
  final key is never adopted into a generation: an object no generation lists
  is only ever collected (#891).

The read needs no fence, on DSQL included. A process that can write a value
only the new declaration admits passed the start-up check, so it started after
the apply committed. Every such value the export read was committed before the
export finished, so a snapshot taken after the export contains the apply too.

Three cases the table leaves open were ruled by the owner on 2026-10-26
([#733](https://github.com/Lychee-Technology/forma/issues/733)): every
`items_type` change is refused; every `valueType` change the table does not
list is refused; and a binding change alone is allowed, while a type change
and a binding change in one apply are refused, so that each is judged
against the storage it actually runs on. A binding change is still refused
when it binds the attribute to a main column the ledger has recorded for
another attribute (#741, under [Generations](#generations)), and
`apply-schema` never records the binding of an EAV-only attribute to a main
column: `apply-promotion` does, after it has moved the stored values
([EAV-to-bound promotion](#eav-to-bound-promotion-742), #742).

One binding change also reads stored data (#842): `iso8601` to `rfc3339` on
the same column is allowed as a binding change, but `apply-schema` refuses it
while the column still holds a whole-second `iso8601` image (one naming no
instant, which the tool lists and leaves for repair, included), and names the
schema, attribute, column and remaining count. It counts with the
`migrate-rfc3339` tool's own query, so the two agree on what is left
([rfc3339-storage-contract.md](rfc3339-storage-contract.md#migrating-from-iso8601-842)).

### Generations

**Implemented (#733).**

- A generation is a per-schema monotonic number plus a content hash, a
  SHA-256 over the JSON Schema file and its attributes file. Every edit is a
  new generation, including one that changes no attribute. The active
  generation is the `active_generation` column of the schema registry table;
  NULL means the schema has no baseline. Two tables named after the registry,
  `<registry>_generation` and `<registry>_generation_attr`, keep every
  generation and, per attribute, its ID, name, `valueType`, `items_type`,
  binding and retired flag. They hold plain rows only (no JSONB, arrays,
  foreign keys or sequences), so the same DDL suits Aurora DSQL.
- **Only the control plane records a generation:** `init-db` records
  generation 1 when it registers a new schema; `baseline-schema` seeds an
  existing schema after auditing its stored data against the current
  declaration; `apply-schema` records each later edit. Apply records an
  allowed change without a separate approval step, prints the warning and
  stores it on the generation. It is all-or-nothing: one refused change in
  any schema records nothing, and the refusal names the schema, the
  attribute, the old and new types and the remediation (#730). Concurrent
  runs compare-and-set the pointer in one transaction: the second waits on the first's row lock, then finds the
  pointer moved and records nothing.
- **The data plane only reads:** the server, the Lambda entrypoint,
  `cdc-flush` and `cdc-init` refuse to start when a schema has no active
  generation, or when an attribute they declare is missing from the active
  generation or differs from it in name, type, `items_type` or binding. They
  also refuse a schema whose ledger, in any recorded generation, shows an
  attribute sharing a main column with another while the active generation
  or the declaration holds it as active, or holds as active an attribute
  under the folded parquet name of a different attribute that does (#741).
  Sharers kept retired are allowed: a repaired generation records several
  retired attributes on one column. The gate reads every schema in two
  queries, one for each schema's active generation and one for the main-column
  bindings every recorded generation holds, and the refusal lists each
  failing schema. Lacking
  an attribute the active generation has is allowed: that is an older process.
  A differing retired flag is allowed too, so a process from before a removal
  still starts. So apply runs first, then the data plane rolls. The check runs
  at start; a CDC run already in progress instead reads the active generation
  again after each object's local export and before it is staged under its
  write-once key (see above). The compactor is
  not gated, because it loads no declaration.
- The control-plane steps that must load a declaration the ledger does not
  hold yet, or report on one, load it ungated: `init-db`'s declared-index and
  unique-key steps and `validate-schema-consistency`. The directory-mode
  registry (`NewFileSchemaRegistryFromDirectory`), which has no database to
  gate on, is confined to `cmd/sample` and the benchmark harness. A guard test
  (`TestGateBypassesStayInTheControlPlane`) fails when any other production
  code uses one of these entry points.
- A removed attribute keeps its ledger entry, with its type and binding,
  permanently, and every later generation carries it as retired. Its ID stays
  bound to its recorded name. Declaring it again under that name is judged
  against the retired entry by the same rules as a change to a live
  attribute: re-adding a retired `numeric` as `bigint` is refused as a
  narrowing, while a change the table allows goes through. Declaring the ID
  under a different name is refused, so a rename stays a removal plus an
  addition under a new ID.
- A main column is never handed from one attribute to another (#741). A
  column's stored values carry no attribute, so `apply-schema` refuses to bind
  an attribute to a main column it does not already hold when any recorded
  generation of the schema bound a different attribute to it: a removed entry,
  hand-deleted from the attributes file or not, one that has since moved away,
  or one that moves away in the same apply. The check covers the whole
  generation the apply would record, carried entries included, and reads
  ledger entries only, never stored values; a column is therefore never
  released, and a read-only alias of a system column is exempt. A release
  before #741 could record two attributes on one column, at the same time or
  one after the other; each of them may have read, and flushed to parquet
  under its own name, the other's values. While such an attribute is active
  in the active generation or in a process's declaration, the process is
  refused at start, and every apply that keeps one active is refused. So is
  an attribute an earlier release recorded under such an attribute's name,
  folded as DuckDB resolves parquet columns, since its federated reads serve
  the objects flushed under that name. The repair retires every one of them
  for good, and no other attribute may take the column or their names; it
  moves no stored value. See
  [Main-column ownership in the generation ledger](./schema-consistency-migration.md#main-column-ownership-in-the-generation-ledger-741).
  The ledger's history starts at a schema's baseline, so a binding from before
  it is not known.
- Rollback is a roll-forward: a new generation with the old content, judged by
  the same rules.

Accepted consequences: once a widening or `bigint → numeric` is applied, a
process still on the old `SCHEMA_DIR` refuses to start, including a Lambda
cold start or a scale-out during the rollout, and applying the old
`SCHEMA_DIR` again is refused. Rolling the code back with the new `SCHEMA_DIR`
works. `bigint → numeric` is one-way; its reverse needs #730.

### Upgrading an existing deployment

A deployment that predates #733 has no ledger, and the enforcing release
refuses to start on it, naming this procedure. Run it once, before the first
start on that release, with the `SCHEMA_DIR` the deployment runs today:

1. **Add the ledger.** On PostgreSQL, run `init-db` with the deployment's
   `-schema-table`. It adds the `active_generation` column and creates both
   ledger tables, all `IF NOT EXISTS`. On Aurora DSQL `init-db` cannot run yet
   (#690), so run these statements by hand, with `schema_registry` replaced by
   the configured registry table name:

   ```sql
   ALTER TABLE schema_registry ADD COLUMN IF NOT EXISTS active_generation BIGINT;
   ALTER TABLE schema_registry ADD COLUMN IF NOT EXISTS frozen_at BIGINT;
   ALTER TABLE schema_registry ADD COLUMN IF NOT EXISTS freeze_seq BIGINT;
   ALTER TABLE schema_registry ADD COLUMN IF NOT EXISTS writer_floor BIGINT;
   CREATE TABLE IF NOT EXISTS schema_registry_generation (
       schema_id SMALLINT NOT NULL, generation BIGINT NOT NULL,
       content_hash TEXT NOT NULL, recorded_by TEXT NOT NULL,
       recorded_at BIGINT NOT NULL, warnings TEXT NOT NULL DEFAULT '',
       PRIMARY KEY (schema_id, generation));
   CREATE TABLE IF NOT EXISTS schema_registry_generation_attr (
       schema_id SMALLINT NOT NULL, generation BIGINT NOT NULL,
       attr_id SMALLINT NOT NULL, attr_name TEXT NOT NULL,
       value_type TEXT NOT NULL, items_type TEXT NOT NULL DEFAULT '',
       column_name TEXT NOT NULL DEFAULT '', encoding TEXT NOT NULL DEFAULT '',
       retired BOOLEAN NOT NULL DEFAULT FALSE,
       PRIMARY KEY (schema_id, generation, attr_id));
   ```

   Run each statement on its own, outside an explicit transaction: DSQL
   runs one DDL statement a transaction. CI runs exactly these statements
   this way through MiniStack's strict proxy (see "What has been checked"
   below). That is an emulator result. Whether a
   real cluster accepts `ALTER TABLE … ADD COLUMN` is still unverified
   (#821). If it refuses, stop and raise it on #821: the pointer cannot live
   anywhere else without a code change.
2. **Stop the old release's writers and exporters.** Stop every server,
   Lambda function and embedder of the old release that writes, and every
   `cdc-flush` and `cdc-init` run. A Lambda function cold-starts on its next
   invocation, so disable its triggers or set its reserved concurrency to
   zero. Pause the compactor and `manifest-reconcile --gc`, so the live
   object set stays the one the baseline audits. Everything
   stays stopped until step 4 starts the enforcing release in its place.
   The old release has no gate: a process of it that writes during the
   baseline or after it can store a value the baseline never audited, and
   nothing audits it afterwards. For example, a process still on an older
   `SCHEMA_DIR` that declares `numeric` writes `1001.5` where the baseline
   records `integer`. The upgrade is therefore a write outage that lasts as
   long as the baseline, which reads every row and every live object once.
   `baseline-schema --dry-run` can run beside the old release beforehand: it
   reports what the baseline would refuse, so the data can be corrected
   before the outage.
3. **Baseline.** Run `baseline-schema` with the deployment's `-schema-dir`
   and either `--s3-bucket` (the server's `DUCKDB_S3_BUCKET`) or
   `--no-parquet-tier` when there is no lakehouse tier.
   It audits Postgres with the width, `numeric` and storage-domain censuses,
   and decodes every live parquet object in full and checks it with a domain
   scan. The live objects are the ones a federated read scans: each schema's
   published generation (`docs/publication-protocol-v2.md`); a schema whose
   record is not `PUBLISHED` has none. It refuses, recording nothing, when stored data contradicts the
   declaration or cannot be read. Correct the data or the declaration and
   run it again; converting stored values is a migration (#730). `--dry-run`
   reports the audit without recording. On DSQL, pass the IAM token as the
   database password. That path has not been run against a cluster (#821),
   and whether the token outlives a long audit is unmeasured (#743).

   It also refuses, recording nothing, when a schema's stored data changed
   while it was audited. The transaction that records the baseline reads
   each schema's `entity_main` row count and version sum, and its live
   object set, again, and compares them with what they were when that
   schema's audit began. A create or a delete moves the count, an update
   raises the row's version (#274), and an export or a compaction changes
   the object set. The check catches a writer or exporter that step 2
   missed while it is still running. It cannot catch one that only writes
   after the baseline commits, which is why step 2 keeps them stopped.
4. **Start the release.** Start the enforcing release in place of the old
   one, and resume the compactor. Do not start the old release again. Later
   declaration edits go through `apply-schema` before the data plane rolls.
   `build-unique-keys` loads the declaration through the same gate, so a key
   build pending on the deployment runs after the baseline; before it, the
   tool refuses, naming the missing baseline.

#### What has been checked

`TestLedgerUpgrade*` in `cmd/tools/` (#738) runs this procedure on a
deployment from before the ledger: steps 1 and 3, `apply-schema`, the
data-plane start and the generation re-read each CDC batch makes. It runs on
PostgreSQL in CI's Test job, and through MiniStack's strict DSQL proxy, with
the parquet tier on MiniStack's S3, in `make test-dsql-ministack`.
[MiniStack strict DSQL lane](dsql-ministack.md#the-ledger-upgrade-suite)
lists what each step covers.

Neither run is Aurora DSQL evidence. These remain for a real cluster (#821):

- that DSQL accepts the step 1 statements;
- that `baseline-schema` and `apply-schema` connect with an IAM token as the
  password, and how long an audit runs against the token's lifetime (#743);
- how two concurrent `apply-schema` runs fail under optimistic concurrency.
  Locally the loser waits on a row lock, then fails with
  `ErrGenerationConflict` (PostgreSQL) or `40001` (MiniStack's REPEATABLE READ
  backend). On DSQL it is expected to fail at COMMIT with `40001`, recording
  nothing, which has not been observed;
- the data-plane start and the CDC re-read on a cluster.

### Why query-time casting is not migration

Making the parquet legs read old values with `TRY_CAST` at the new type was the
alternative #710 named. It would stop the statement failures, but `1e30` would
read as absent and `1000.5` as `1000`. A query whose filter keeps an
incompatible row would then silently answer values that no longer exist
anywhere, and a predicate on the attribute would match against the cast value
(the `ratio equals 1001` case above). A query whose filter excludes every
incompatible row would not be affected. `TRY_CAST(...) = NULL` is a lost value,
not a migrated one. The cast also runs on every query and forever: nothing is
ever converted, so a later reader still sees the old type underneath.

### Comparison with PostgreSQL's `ALTER COLUMN TYPE`

A strongly typed OLTP database changes a column's type in one statement that
converts every stored row, and either the whole change commits or none of it
does. D2 keeps the all-or-nothing half of that principle and drops the
conversion: a change that would need any stored value converted is refused,
and an allowed change needs none, except the rounding that `bigint → numeric`
accepts in a `bigint_*` column.

Forma's default is **stricter than PostgreSQL**, on purpose. PostgreSQL
`ALTER TABLE … ALTER COLUMN r TYPE bigint` over a `float8` column fails the
statement on `1e30` ("bigint out of range"). Over `5, 1000.5, 1001.5` it
succeeds and stores `5, 1000, 1002`, rounding half to even. Its `numeric`
cast rounds half away from zero (`1000.5::numeric::bigint` is `1001`). Forma
refuses `numeric → bigint` whatever the values. A rounding conversion is a
migration policy an operator chooses (#730), never an implicit consequence of
editing a declaration.

### Physical storage precision

A logical value of the new type is not necessarily one the bound column can
store exactly. A `bigint` in a `double_*` column keeps only its float64 image,
which is exact within ±2^53, and the write funnel admits exactly
`[-9007199254740992, 9007199254740992]` there (#590); an EAV-only `bigint` has
the same limit. That is why `bigint → numeric` is exact in those storages,
while a `bigint_*` column holds the full int64 and is not. In the measurement
above, `2^60` and `2^53 + 2` read back as int64 values the funnel would
refuse, and the census reports them. A `numeric` value written as
`9007199254740993` was already stored as `9007199254740992` under `numeric`
(#205), so no migration can recover the written digits.

### What the code does today

- **Implemented (#733):** `apply-schema` refuses every change the table
  refuses, whether it came from `generate-attributes` or a hand-edited
  attributes file, and a data-plane process refuses to start on a declaration
  that is not the active generation ([Generations](#generations)). Pinned by
  `TestJudgeFollowsTheD2Table`, the `cmd/tools` apply and baseline
  integration tests, and the production harness's `TestApply*` scenarios.
- **Implemented (#732):** `generate-attributes` keeps an existing attribute's
  `valueType` and `items_type` while the JSON Schema still maps it to the same
  family (numeric, text/uuid, date/datetime, bool, list), so a hand-set
  `bigint` bound to `double_01` no longer comes back as `numeric`. A change of
  family is refused for live and retired attributes alike; every refused
  attribute is listed and the attributes file is left unchanged
  (`TestGenerateAttributesRefusesFamilyChange`). It cannot see a change made
  by editing the attributes file by hand.
- **Implemented (#732):** before the main scan, a federated read judges every
  live parquet object holding a column whose type the declaration does not
  export. A lossless widening (SMALLINT under `integer`) reads as before. A
  pair the values decide (DOUBLE under `bigint`, BIGINT under `integer`, text
  under a number) is proved by one bounded scan of the object for a violating
  value, using the domain of the bound column (±2^53 for `bigint` in
  `double_*`). A different family, or a list element, is refused from the
  footer alone. A violation fails the read with
  `forma.ParquetTypeIncompatibleError`, which names the schema, attribute,
  declared type, bound column, object and offending value (text values are
  not quoted). It is never degraded to a Postgres-only answer, and nothing is
  pruned or rewritten. That holds while another listed object's corruption
  verdict is cached too: the cached refusal type-checks the rest of the set
  first (#722). A manifest-listed object whose footer or proof cannot
  be read fails the read closed with the usual read-failure classification,
  so a corrupt object still fails or degrades as #722 specifies. Pinned by
  `TestCheckTypesProvesValuesUnderTheNewDeclaration` and the production
  harness's `TestTypeGuard*` scenarios.
- **Implemented (#733):** a BIGINT object under a `numeric` declaration
  reads as lossless, rounding a value beyond ±2^53, as the OLTP route does.
  Both routes answer the same rounded value
  (`TestApplyWarnsOnBigintToNumericInABigintColumn`). Reaching it exposed a
  defect older than D2: the DuckDB route read every `numeric` attribute bound
  to a `smallint_*`, `integer_*` or `bigint_*` column through `database/sql`'s
  float-to-integer conversion, which refuses any whole value from `1e6` up, so
  such a read failed. It now converts a whole float64 exactly.
- The guard reads only what parquet footers show, so a redeclaration that
  keeps the exported type is invisible to it: `numeric → integer` or
  `numeric → smallint` on an EAV-only attribute (all DOUBLE),
  and `bigint → date` (both BIGINT). Since #733 such a redeclaration is
  refused up front, and `baseline-schema` scans values, list elements
  included, before it blesses a declaration. `bigint → date` stays
  undetectable from stored data (see below).
- The OLTP route is protected row by row for some types: a bound or EAV
  `bigint` image that names no int64 (#590), and a bound or EAV
  `smallint`/`integer` image outside its declared type (D1, #729), are
  refused on read.

### Why enforcement is not a narrow patch

Before #733, fail-closed enforcement needed two things the code did not have:

1. **A record of the active declaration** that every process checks before it
   serves. Previously there was nothing to compare a new declaration against, and a
   check inside one tool would be bypassed by every other process.
2. **A baseline for existing deployments.** The first record of a schema that
   already holds data must not bless a declaration the data contradicts, so the
   baseline audits the stored data once, on every tier. In Postgres, every
   stored value the OLTP read would refuse refuses the baseline, judged by the
   read's own rule, list elements included:
   - an integer outside its width (the width census);
   - a `numeric` or `bool` in `eav_data`, or a `numeric` in a `double_*`
     column, that is not a finite float64: NaN, an infinity, or a magnitude a
     float64 overflows on;
   - a `date` or `datetime` in `eav_data` that is not a whole number of epoch
     milliseconds within ±2^53;
   - a `uuid` in `eav_data` that `uuid.Parse` refuses;
   - a value in the other `eav_data` value column (`value_text` holds `text`
     and `uuid`, `value_numeric` every other type);
   - a `bool_text` column value other than `"1"` and `"0"`, and an `rfc3339`
     column value that does not parse as RFC 3339.

   The `eav_data` rules cover the records a column-bound attribute kept
   from before its promotion too. No read decodes such a record any more
   (#742), but `repair-retained` moves one into its column only when the
   declared type admits its value, so the baseline still refuses one that
   does not.

   An `rfc3339` column value that parses but is not the canonical image of
   its instant (an offset, a fraction of other than three digits, a
   whole-second image) does not refuse the baseline, since the read serves
   its row. The baseline lists each one with its row and repair kind,
   because the PostgreSQL route and the DuckDB tiers can answer differently
   on it ([rfc3339-storage-contract.md](rfc3339-storage-contract.md), #842).

   Every parquet
   object's footer is read, so a missing or unreadable object refuses the
   baseline even when its manifest entry lists column types, and every object
   is decoded in full, so a corrupt data page refuses it even under a column
   the footer settles. The baseline therefore reads every live object once.
   The footer settles compatibility only when it shows a type whose every
   value the declaration admits. Otherwise the baseline scans the object's
   values for one outside the declared domain, as Phase 1's proof does, and
   refuses the baseline if it finds one or cannot read the object. The domain
   is the one the declaration's storage admits, which is narrower than what a read
   converts: a `bigint` kept as a float64 image (EAV-only, a `double_*`
   column, a list element) admits ±2^53, as the write funnel and the width
   census do, and so does an EAV-only `date` or `datetime`; `numeric` admits
   only finite values; and a `uuid` exported as text admits only text
   `uuid.Parse` reads. A footer that shows the
   declaration's own export type does not settle it: an EAV-only `integer`
   exports DOUBLE, like `numeric`, so an object holding `1001.5` from an earlier
   `numeric` declaration has the same footer as valid `integer` data.

   A value scan proves the domain, not the meaning. A column that held `bigint`
   values and is now declared `date` passes, because every in-range int64 is a
   valid epoch-ms. No stored data records such a reinterpretation, so the
   baseline cannot detect it.

   The audit describes the data as it was while the audit ran. A process of
   the release before the ledger has no gate, so nothing would refuse a value
   it writes during the baseline or after it. The upgrade therefore stops
   those processes before the baseline and replaces them with the enforcing
   release, and the baseline refuses to record when a schema's rows or live
   objects changed during its audit (see "Upgrading an existing deployment").
   This is a one-time boundary, not the write fence below.

The first version of D2 needed two more: a check of every tier's data on each
activation, and a write fence against old-generation processes. The amendment
removed both by deciding each change from the types alone, as the D2 decision
above explains.

The mechanism is decided on #710 and implemented by #733: the ledger and the
start-up gate are the first need, and `baseline-schema` the second. Phase 1
(#732) still catches, on the federated read, any object that history from
before the gate left behind.

### Existing incompatible deployments

**Identify one.** Since #732 the federated read names it. The HTTP response
carries only the `parquet_type_incompatible` class, the schema id and an
`error_id`; the server's log line for that `error_id` names the attribute, the
object and the offending value. More generally, an attribute is affected when
a live parquet file holds its column at a type the current declaration does
not losslessly contain. For
example, the manifest lists a `DOUBLE` column `ratio` while `ratio` is now
declared `bigint`. Every Protocol V2 manifest entry names each file's column
types (`columns`); `DESCRIBE SELECT * FROM read_parquet('<file>')` in DuckDB
gives the same answer directly from the object. `validate-schema-consistency` reports the Postgres
side: a bound `bigint` in a `double_*` column outside ±2^53 or non-integral, a
bound `smallint`/`integer` outside its type, and EAV-only integers outside
their width.

**Recover.** These steps were measured on the harness:

- Restoring the previous declaration, by restarting every process on the
  earlier `SCHEMA_DIR`, brings federated reads back with the old values intact.
  `1e30` and `1000.5` read as stored. This is the supported recovery. On a
  release with the ledger, the upgrade's baseline refuses the current
  declaration of such a deployment; run it on the earlier `SCHEMA_DIR`
  instead, which the stored data matches.
- Rewriting every affected row through the API and re-flushing does **not**
  clear the failure. The superseded version of each row stays live in parquet,
  and the cast still reaches it. A compaction pass in the same harness promoted
  the delta files to base without merging them, so the old versions stayed. The
  harness never triggered a merging compaction, so whether one would drop them
  is unknown.

After restoring, activating the new type is a migration (#730): decide per value
what it becomes, rewrite Postgres, replace the old-typed parquet, and verify
every tier before switching.

**Do not** delete, rewrite, round, truncate, NULL, or requeue production values
or parquet objects to make a redeclaration work without an explicit decision.
Each of these is destructive or lossy. A requeue in particular re-exports
Postgres values but leaves the superseded parquet versions in place.

### Explicit migration (Future, #730)

A supported way to change a type with an operator-chosen conversion policy,
covering Postgres rows, parquet rewrite, CDC and manifest coordination,
activation, write isolation and rollback, is a separate capability (#730). D2
does not depend on it: fail-closed enforcement refuses and keeps the old
schema.

## EAV-to-bound promotion (#742)

Decided 2026-11-24 (`DEC-EAV-RETAINED`,
[C3 of #710](https://github.com/Lychee-Technology/forma/issues/710#issuecomment-7136696463)):
an explicit lossless backfill, neither a permanent fallback to `eav_data` nor
a deletion.

### Context

Binding an EAV-only attribute to a main column changes where its values are
read from, and the values written before the binding are `eav_data` records.
Until #742 `apply-schema` recorded the binding and left those records where
they were, and the routes disagreed about them. The whole-row read answered
the record whenever the row had one, even beside a column value. The CDC
export, the PostgreSQL route's filters and sort keys, and the unique keys
read the column alone. A row still unflushed when the binding was recorded
read its value on the OLTP route and NULL from its parquet copy, and a filter
on the attribute missed a row whose read showed the value.

### Decision

**Policy.** A column-bound attribute's value is its main column, on every
route. A binding is recorded only once the column holds what `eav_data`
holds for the attribute on every row, and never while a writer could still
store the attribute in `eav_data`. A promotion that cannot be completed
leaves the previous generation active and its data as it was.

**Implemented.**

- **`apply-schema` refuses the binding** and names `apply-promotion`
  (`schemaledger.Judge`, verdict `NeedsBackfill`). It refuses outright what
  no backfill exists for: a binding to a system column, which no write
  reaches, and a retired attribute declared again with a binding, which is
  declared again EAV-only first. A promotion onto a main column any attribute
  has held is refused by the ownership rule, including a column the attribute
  itself held before it became EAV-only: the backfill could not tell the
  values left there from its own.
- **`apply-promotion --schema <name>`** records a declaration whose only
  changes are promotions, in one run:
  1. *Freeze.* It marks the schema frozen on its registry row. While frozen,
     every write of the schema is refused and `apply-schema` records nothing
     for it. Reads are unaffected.
  2. *Drain.* It waits until no write that began before the freeze can still
     commit ([the fence](#the-promotion-fence)), counted on Aurora DSQL from
     a stamp taken after the freeze committed.
  3. *Backfill.* A page of rows a transaction, it takes each row's write
     lock, reads the row, and makes each promoted column hold the image of
     the attribute's record. It writes the image over a NULL or different
     column and clears a column value the row has no record of. It keeps the
     records, and changes no row's version and no `change_log` entry: until
     the binding is recorded nothing reads the column. A row that holds an
     attribute the ledger once recorded retired is the exception: it is
     queued for the next flush ([Tiers](#tiers)).
  4. *Activate.* One statement records the generation, lowers the freeze and
     makes the new generation the schema's writer floor.

  `--dry-run` reports what a run would move and freezes nothing. `--abort`
  lowers a freeze a run that died left behind.
- **The image is lossless by the read's own measure**
  (`transform.PromotionImage`). The record is decoded by the EAV-only read,
  so a value that read refuses (#729) has no image. The value is stored by
  the write funnel's fit check and column store, and the stored image is
  decoded by the bound read; the two answers must be equal. A record with no
  image is listed with its row, nothing is recorded, and the freeze is
  lowered. Repair the value through the API and run again.
- **The whole-row read ignores a retained record only when the column holds
  the record's own image, and refuses the row otherwise**
  (`transform/retained.go`). A record behind a NULL column, under a
  system-column alias, or beside a column that holds another value (or one
  it has no image to compare with) is the only copy of its value. It can
  only come from a binding recorded without a backfill, by a release before
  #742, or from direct SQL. Answering the column would hide the value and let
  the next update, which replaces the row's `eav_data` records, delete it, so
  the read fails with a consistency error naming the row, the attribute, the
  column and `repair-retained`, and so does an update's merge base.
- **`repair-retained --schema <name>`** judges the records a schema keeps
  under the attributes its active generation binds, retired ones included.
  It moves a record into a NULL column of an active attribute, advances the
  row's version, brings
  its unique-key entries in line and queues it for the next flush, because
  the published copy was exported from the NULL column. It never overwrites
  a column that holds a value on its own judgement: a record that conflicts
  with its column is listed and left, and its row stays refused, until the
  operator settles it with `--keep-column` (delete the record; its value is
  lost) or `--keep-record` (move its value into the column, advance the
  version and queue the row). `--delete-mirrored` deletes the records the
  columns hold; pass it only once every process runs a declaration that
  binds the attribute. `--discard-aliased` deletes a record under a
  system-column alias. It exits non-zero while it lists a record. A record
  under a retired attribute is listed and never moved: no flush exports a
  retired attribute, so the row it would queue is published without the
  value, and declaring the attribute again is an ordinary apply that
  republishes nothing. The column would then answer a value its clean copy
  lacks. Declare the attribute again first; its row is refused until the
  repair moves the record, and a flush on that declaration publishes it.
- **`validate-schema-consistency`** reports each retained record the column
  does not hold as a failure, by row, and the mirrored ones as one
  informational line a schema
  ([migration guide](./schema-consistency-migration.md#records-kept-from-before-an-eav-to-bound-promotion-742)).

### NULL and conflict rules

| a row holds | before the binding is recorded (`apply-promotion`) | once it is active (`repair-retained`, reads) |
|---|---|---|
| a record, column NULL | the image is written | the read refuses the row; the repair writes the image and queues the row |
| a record, column holds its image | nothing to do | the read answers the column; the record is deleted with `--delete-mirrored` |
| a record, column holds another value | the image overwrites the column | the read and every update refuse the row; the repair lists it and leaves both until `--keep-column` or `--keep-record` |
| no record, column holds a value | the column is cleared | the column is the value |
| a record with no lossless image | listed; nothing is recorded | listed and left; the read refuses the row; `--keep-column` deletes it when the column holds a value |

Before the binding is recorded the record wins, because the attribute is
EAV-only for every process and the only values the column can hold are an
earlier run's, which a write has since outdated. Once the binding is active
the column wins by default, because every route already answers it, but a
record it differs from is never dropped without the operator's choice. An update of a row
through the API stores the column and deletes the row's retained records in
the same transaction, and an `Unset` clears both.

### The promotion fence

The freeze and the writer floor are three nullable columns on the schema's
registry row, beside the active generation: `frozen_at`, `freeze_seq` and
`writer_floor`. Each control-plane step is one conditional write of that row
(`schemaledger/fence.go`), which PostgreSQL orders through the row's lock and
on which Aurora DSQL fails the later of two overlapping commits:

- a run that freezes, or takes over a freeze an earlier run left, gets the
  next `freeze_seq`, and once that freeze has committed it starts the drain
  in a second transaction, which stamps `frozen_at` and takes the next
  `freeze_seq` again. Only that second number is one a page or the
  activation can name;
- every backfill page and the activation name that number and commit only
  while it is the one in force, so a page of a run that was aborted or taken
  over writes nothing, and a generation is never recorded under a freeze
  that ended;
- `apply-schema` moves the pointer only while the schema is not frozen;
- a repair page commits only while the generation it judged against is
  active.

Every write transaction checks the row before it locks its first row of the
schema (`internal.WithWriteFence`, installed by the factory). It is refused
while the schema is frozen (`schemaledger.ErrWritesFrozen`), and when the
process loaded a generation older than the writer floor or cannot say which
generation it loaded (`ErrWriterSuperseded`): such a process stores the
attribute in `eav_data`. Both are plain errors, a 500 on the HTTP API, and
nothing is written. The generation is the one the factory's own gate
admitted, and the factory refuses a caller-supplied registry that stores an
attribute differently from that gated declaration.

How a freeze excludes a write already in flight depends on the engine:

- **PostgreSQL.** The writer takes a shared transaction advisory lock before
  it reads the row and keeps it until it ends, and the freeze takes the lock
  exclusively. A freeze therefore waits for every write that read the schema
  unfrozen. Every write transaction runs at READ COMMITTED, so the read
  after the lock sees the freeze.
- **Aurora DSQL.** DSQL has no locks and a read conflicts with nothing, but
  it ends every transaction five minutes after it began. A freeze there is
  in force only once its drain is five and a half minutes old on the
  database clock: neither a page nor the activation matches the row earlier
  (`schemaledger.DSQLDrainMillis`). The drain is counted from the start of
  the transaction that stamped it, which begins only after the freeze
  committed (`PendingFreeze.StartDrain`). `NOW()` is a transaction's start,
  so the freeze statement's own time says nothing about when the commit
  became visible: a writer that began just before a slow commit read the
  schema unfrozen, and every such writer began before the stamp. A run that
  takes over a freeze waits a whole drain again, since the freeze it took
  over may never have been stamped.

### Tiers

A promotion needs no publication step for an attribute that was never
retired. The backfill changes no value any process reads before the
activation, and at the activation each column holds the value every
published copy of its row was exported from: a copy flushed under the
EAV-only declaration carries the attribute from the EAV pivot under the same
name, and a row still unflushed is exported from the column after it. A CDC
run that started before the activation stops before it stages anything it
read afterwards, as for every new generation ([Decision](#decision-1),
#733).

An attribute the ledger records retired in any earlier generation is the
exception (`schemaledger.EverRetired`). A flush while it was retired
published its rows without it, and declaring it again EAV-only republished
none of them, so a copy can lack a value the record, and after the backfill
the column, still holds. The backfill therefore queues every row that holds
a value record of such an attribute: it advances the row's version and
upserts its `change_log` entry in the same page. Until the next flush the
dirty set hides the stale copy and the federated read answers the row from
PostgreSQL; the flush then publishes it with the value, from the EAV pivot
before the activation or from the column after it. `apply-promotion`
reports how many rows it queued, and `--dry-run` how many it would. History
starts at the schema's baseline, as for the ownership rule.

A CDC run through a caller-supplied registry that tracks no generation
cannot say which declaration it loaded, so it is fenced by the registry row
instead (`cdc.ErrGenerationUnverifiable`): it needs
`Config.SchemaRegistryTable`, and refuses a schema whose writer floor is set
(a promotion has bound one of its attributes) or that is frozen (a promotion
is backfilling it), before its first export and again before it stages each
object. Without the table it refuses every schema. Such a run would
otherwise export a row written after the promotion from `eav_data`, without
the promoted value, and mark it flushed. A promoted schema is flushed through
a registry the generation gate admitted (`factory.NewFileSchemaRegistryContext`,
which `cdc-flush` and `cdc-init` use).

A run through a registry the gate admitted is checked against the active
generation's entries as well as its number (`schemaledger.RequireExportable`,
`cdc.ErrDeclarationIncomplete`). The gate admits a declaration that lacks an
attribute the active generation holds, or holds it retired, as a process
older than an addition or a re-declaration, and labels it with the active
generation, so `RequireUnchanged` alone passes it. A flush through it would
publish a row written since without the attribute and mark it flushed:
after a promotion, a write to the promoted column; before one, a write of an
attribute added or declared again since that declaration. The run refuses
such a schema before its first export and before staging each object, and
the rows stay queued until a run on the recorded declaration flushes them.
Writers are still admitted on such a declaration: they write nothing of the
attribute.

`repair-retained` does publish: a row whose record sat behind a NULL column
was exported with NULL, so the repair queues it at a new version. It does so
only for an active attribute ([Decision](#decision-1)): the flush that
consumes the queued row exports what its declaration holds, and that
declaration holds every active attribute.

### Limits

- **A release before #742 is not fenced.** Its processes check no fence.
  Upgrade first: run `init-db` (on Aurora DSQL, the three `ALTER TABLE`
  statements under [Upgrading](#upgrading-an-existing-deployment)) and
  replace every process, and only then promote. A process of an earlier
  release that is still on a declaration from before a binding can write an
  `eav_data` record after `repair-retained` judged its row; the read then
  refuses that row and the validator reports it. Restarting every
  earlier-release process once before the repair is an operator-attested
  precondition (owner decision on
  [PR #952](https://github.com/Lychee-Technology/forma/pull/952#issuecomment-7259989986),
  2026-11-29); no tool checks it.
- **A deployment whose registry lacks the fence columns** refuses every
  write, naming `init-db`, until they are added.
- **Writes of the schema stop for the length of the backfill**, which reads
  every row of the schema once. Reads continue.
- **A unique key over a promoted attribute is built again before the data
  plane starts.** The key records the storage it was built from
  ([Unique keys](unique-keys.md), #651), and a promotion changes that storage
  without touching the key tables. A process on the promoted declaration
  refuses to start, naming the `build-unique-keys` command, until that
  command has derived the key from the column. Run it right after the
  promotion: every writer on the old declaration is already refused.
- **A process still on the old declaration keeps answering reads** from
  `eav_data` until it is restarted, so after the first write under the
  promoted declaration it can answer a stale value. Its writes are refused.
  Roll the data plane right after the promotion, as after `apply-schema`.
- **A CDC run through a caller-supplied registry** that tracks no generation
  can never flush a schema once it is promoted: it is refused rather than
  trusted ([Tiers](#tiers)). It is still not stopped by an ordinary apply
  (#733), so before any promotion it can export a schema on a declaration
  that lacks an attribute added since. `cdc-flush` and `cdc-init` use the
  gated registry.
- **CDC rolls with the declaration.** After `apply-schema` or
  `apply-promotion` adds, declares again or binds an attribute, a CDC run
  still on the previous `SCHEMA_DIR` refuses the schema
  (`ErrDeclarationIncomplete`) until it is rolled onto the recorded one. Its
  rows stay queued and the federated read answers them from PostgreSQL
  meanwhile.
- **Aurora DSQL** has run none of this. The fence's statements have no
  PostgreSQL-only construct besides the advisory lock, which the DSQL engine
  does not send, and the commit-time conflict the conditional writes rely on
  there is DSQL's documented behaviour for two transactions that write one
  row; neither PostgreSQL nor MiniStack reproduces it (#821).
- **Not covered:** binding a bound attribute to another column, or back to
  EAV-only, leaves its values in the old column. Both are allowed today, and
  both are outside #742. Declaring a retired attribute again does not
  republish the rows flushed while it was retired, so until those rows are
  written again their copies lack it (#294, #342: retirement is effectively
  irreversible for flushed rows). A promotion of such an attribute
  republishes them, and `repair-retained` moves no value under a retired
  binding, so neither tool adds a row to that set.
