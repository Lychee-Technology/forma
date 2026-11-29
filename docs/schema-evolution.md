# Schema Evolution and Declared Types

This page records the owner's decisions on what a declared `valueType` means
for stored data, and what Forma does when a declaration changes. It is the
canonical record for D1 (#708) and D2 (#710). Other pages link here rather than
repeating it.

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
`smallint` or `integer`, and every element of a list of either. The refusal,
the update behavior and the repair are the ones above. An `eav_data` record a
column-bound attribute kept from before an EAV-to-bound promotion is no
read's value since #742. The promotion's backfill refuses one the declared
type cannot hold, by the same rule (see
[EAV-to-bound promotion](#eav-to-bound-promotion-742)).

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
version and `change_log` after the failed update). A record a column-bound
attribute kept is no read's value since #742, so it fails neither a read nor
an update, and an update removes it (`TestEAVIntegerRetainedRecordIsNoReadsValue`).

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
   under the same type.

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
another attribute (#741, under [Generations](#generations)).

Two binding changes also read stored data. `iso8601` to `rfc3339` on
the same column (#842) is allowed as a binding change, but `apply-schema` refuses it
while the column still holds a whole-second `iso8601` image (one naming no
instant, which the tool lists and leaves for repair, included), and names the
schema, attribute, column and remaining count. It counts with the
`migrate-rfc3339` tool's own query, so the two agree on what is left
([rfc3339-storage-contract.md](rfc3339-storage-contract.md#migrating-from-iso8601-842)).
An EAV-to-bound promotion (#742) is refused until its backfill is complete,
as the next section describes.

### EAV-to-bound promotion (#742)

**Decided 2026-11-24** ([owner decision](https://github.com/Lychee-Technology/forma/issues/710#issuecomment-7136696463),
DEC-EAV-RETAINED): a promotion converts its data by an explicit, lossless
backfill. Retained `eav_data` records are neither a permanent fallback the
reads keep consulting nor data a promotion deletes.

An EAV-to-bound promotion binds an EAV-only attribute to a main column under
the same type. The rows written before it hold the attribute in `eav_data`.
Until #742 the routes disagreed about those records. The whole-row read
decoded them when the column was NULL. The CDC export, the PostgreSQL route's
filters and sort keys, and the unique-key path read the column alone. A row
still unflushed when the promotion rolled out therefore read a value on OLTP
and NULL from its parquet copy, and a filter on the attribute missed a row
whose OLTP read showed the value.

**Rule: a column-bound attribute's value is its column, on every route.** The
whole-row read and the update's merge base leave out every `eav_data` record
under a bound attribute's id (`transform.unboundRecords`). An update removes
such a record, since its EAV replace deletes every known attribute id of the
row, and an `Unset` removes it too. So a promotion must move the values into
the column before it activates. `apply-schema` refuses the promotion until
every row of the schema mirrors the attribute's record in the column.

**Procedure.** The boundary between the backfill and the activation is
enforced, not left to the operator: from step 1 to step 2 every write of the
schema is refused, and after step 2 a process on the earlier generation is
refused too. Readers keep running throughout, because the backfill leaves the
records in place.

1. `forma-tools backfill-promotion --schema-dir <new declaration>`. It first
   raises the schema's write fence and waits until every write that began
   before it has ended (see **Writers**). Then, for each attribute the
   declaration binds and the active generation records EAV-only (retired
   included, since #294 preserves a retired attribute's records), it makes the
   column mirror the record on every row of the schema. Every row it writes is
   queued for the next flush, and so is every row holding a record of an
   attribute the active generation records retired, mirrored or not (see
   **Tiers**). A pass that leaves every row mirrored records itself complete
   under the freeze it ran in, together with the promotions it covered
   (`backfilled_targets`, `eavpromote.PassKey`). It refuses to run on a declaration `apply-schema`
   refuses, so it never touches a column another attribute holds or held
   (#741), nor a system column (see **System columns**). It exits non-zero
   while any row does not mirror, and lists each such row. The fence stays up
   either way. `--dry-run` raises no fence and changes nothing.
2. `apply-schema` with the same declaration. It refuses the promotion unless
   the schema's fence is up and drained and a backfill pass over exactly the
   promotions this declaration activates completed under that very freeze
   (`promotionstate.Armed`). A pass over another declaration of the schema,
   one that promoted fewer attributes or other ones, arms nothing: it queued
   no row of a promotion it did not cover. A retired attribute whose rows an
   earlier pass queued, before a release and a flush on the old declaration
   consumed them, would otherwise activate with its published rows lacking it
   (`TestApplyRequiresThePassToCoverEveryPromotionItActivates`,
   `TestAPassOverAnotherDeclarationArmsNoActivation`). In the transaction that records
   the generation, it judges every row with the backfill's own verdicts
   (`eavpromote.Verify`) and refuses while any row does not mirror, naming the
   schema, attribute, column and the count of each kind. In the same
   transaction it lowers the fence and raises the schema's writer floor to the
   new generation, but only while the freeze it judged under is still in force
   (`promotionstate.Activate`, see **Release**).
3. Start the new release. The generation gate refuses a process on the
   EAV-only declaration. A process that was already running on it is refused
   at its next write, because it loaded a generation below the floor. A CDC
   run that started before the apply stops before it stages an object
   (`schemaledger.RequireUnchanged`).
4. Once no process of the old declaration runs, `backfill-promotion --cleanup`
   deletes each record of a bound attribute whose column holds it. It keeps
   and lists every other record, and exits non-zero while one is kept.

**Release.** `backfill-promotion --release` lowers the fence without activating
anything, for a promotion that is abandoned or whose listed rows need a
decision first. The active generation stays as it was. The columns the
backfill wrote are read by no process on that generation, and a later backfill
writes them again. Each freeze that raises a lowered fence gets the next
sequence number (`freeze_seq`), and a backfill pass and an activation each
name the freeze they ran under. A release that commits while an apply is
judging its rows therefore makes the activation fail and roll back. So does a
release followed by a freeze again: a writer may have changed a row the apply
already judged. On PostgreSQL the apply writes the state row before it judges
a row, and a release updates the same row, so a release during the apply waits
for it and then re-reads the row. On DSQL, whose reads hold nothing, the
release commits, and the later of the two commits fails. A release that
reaches the row after an activation finds the fence down and lowers nothing
(`TestApplyRollsBackWhenItsFenceIsReleasedDuringIt`,
`TestAReleaseDuringTheApplysJudgementWaitsForIt`,
`TestReleaseAfterAnActivationWaitsAndLowersNothing`).

A backfill pass can outlive the freeze it started under. For example, a
second pass can still be paging when an apply activates the first, or a
release can come mid-pass. Its later pages must not write: once the binding
is active, a writer stores the attribute in the column and deletes its record,
and such a page would judge that value stray and clear it. So every page
first writes the schema's state row in its own transaction, before it takes a
row lock, and matches only while the pass's freeze is still in force
(`promotionstate.Hold`). An apply writes the same row before it judges any row
(`promotionstate.Armed`), and a release, an activation and a freeze write it
too. On PostgreSQL the row lock serializes them. An apply or a release waits
for a page in flight. A page that comes later waits for them, then finds the
fence lowered or replaced, and the pass stops with nothing written. On DSQL the
later of a page and any of them fails at commit. A backfill that writes refuses
to run without the freeze it holds (`eavpromote.Options.Freeze`). The tests
are `TestABackfillPassStopsOnceAnActivationLowersItsFreeze`,
`TestABackfillPassStopsOnceAReleaseLowersItsFreeze` and
`TestAnActivationWaitsForTheBackfillPageInFlight`.

| row | backfill, before activation | cleanup, after activation |
|---|---|---|
| one record, column NULL | writes the record's image | keeps and lists it; `--adopt-retained` writes the image, then deletes the record |
| one record, column holds its image | nothing | deletes the record |
| one record, column holds another value | overwrites the column with the image | keeps and lists it; the column stays the value |
| no record, column holds a value | clears the column | not a candidate |
| a record the column cannot hold losslessly, two records, or an array element | lists the row and leaves it; holds the apply back | keeps and lists it |

Before activation the record wins and a stray column value is cleared. The
ownership rule (#741) guarantees that no recorded attribute was ever bound to
the column, so nothing reads the column yet. Its values belong to nobody (a
binding from before the ledger's baseline, say). Once the binding activates,
every value in the column reads as the attribute, so a value the attribute
never wrote must not survive. After activation the column wins. The cleanup
never writes a column that holds a value, and `--adopt-retained` is only for
the upgrade case below.

**Lossless.** The image of a record is `transform.PromotionImage`'s. It
decodes the record as the EAV-only read does, so a value that read refuses (an
integer image outside its width, #729) is refused. It then stores the value
through the write path's own storage-fit check and main-column store. It reads
the image back through the column read and refuses any image that reads as
another value. A `value_numeric` token whose exact value is not its float64
image (`9007199254740993`, which every read answers as `9007199254740992`) is
refused too: storing the image would lose the token. Images compare exactly.
An `rfc3339` column that holds an offset image of the same instant is
overwritten with the canonical one.

**Writers.** The write fence lives in the schema registry's
`<registry>_promotion_state` table, which init-db creates. Every write
transaction of this release checks it for each schema it writes before it
takes its first row lock (`promotionstate.Fence.Check`, run by the
repository's row locking). The check refuses while the schema is frozen, and
refuses a process whose loaded generation is below the writer floor. A process
that cannot say which generation it loaded is refused once the floor is
raised. The factory takes each schema's loaded generation from its own
generation gate (the metadata loader's), whatever `SchemaRegistry` the caller
supplies. It refuses a registry that serves a schema the gate did not admit, a
declaration the admitted generation does not contain, or, for a registry that
tracks its generations, another generation. A caller's own registry is
therefore fenced like the file registry, and one still on the EAV-only
declaration does not start once the binding is active
(`TestPromotionFenceHoldsAManagerOnACallerRegistry_Integration`).

- On PostgreSQL the check holds a shared transaction advisory lock of the
  schema, and the freeze takes it exclusively. The freeze therefore commits
  only once every write that passed the check has ended, and a write that
  checks afterwards reads the freeze: the write transactions that read under a
  lock run at READ COMMITTED. An `Unset` in flight when the backfill starts
  commits first, and the backfill reads its result instead of resurrecting
  the value it removed. That is the interleaving the `Unset` ruling names
  (`TestPromotionFenceHoldsWritesAcrossVerificationAndActivation`).
- On Aurora DSQL there are no advisory locks and a read never conflicts, so a
  write whose snapshot predates the freeze can still commit after it. DSQL
  ends every transaction within five minutes, so the freeze records a drain of
  five and a half minutes on the database clock. The backfill waits it out
  before it writes, and `apply-schema` refuses until it has passed. Any write
  that begins after the freeze reads it.

Between the freeze and the apply no writer changes a row, on either
declaration. After the apply, a write whose snapshot predates it still reads
the freeze, and any later one reads the floor. The fence binds the processes
of this release and later. A process of an earlier release checks nothing, so
the first promotion after upgrading needs every process of the earlier release
gone. A write that lands without checking the fence leaves its row
unmirrored, and `apply-schema` refuses until a re-run backfills it
(`TestApplyRefusesAPromotionAWriteOutranAfterItsBackfill`).

Each page of at most `--batch-size` rows is one transaction. The default is
500 and the maximum 749, because a row is four changes under Aurora DSQL's
3,000-row limit: its guard row, its column write, its `change_log` entry and
its record's delete. A backfill page also writes the schema's state row, and
749 such rows plus that one still fit. A page takes the lock every writer of its rows takes
before it reads them: the row's advisory lock on PostgreSQL
(`rowguard.VersionLockKey`), its guard row on DSQL. So a cleanup that runs
while the bound declaration's writers run waits for an update in flight and
judges its commit (`TestPromotionPageWaitsForAWriterOfItsRow`). On DSQL, one
of two transactions that write the row aborts with 40001, and a re-run
continues.

**Tiers.** Every row the backfill or `--adopt-retained` writes is queued for
the next flush. Its version advances as an update's does, and `change_log`
gets a slot-0 entry at that version. The parquet copy of such a row cannot be
assumed to hold the value. A promotion recorded before #742 had its rows
exported from the NULL column. An attribute retired while its rows were
flushed was not exported at all, so the backfill of such an attribute queues
every row that holds a record of it on every pass, mirrored rows included. A
pass after a release queues them again. Once queued, the dirty set routes the
row to the hot tier until the flush replaces its copy, and compaction merges
the replacement over the stale one. A flush that runs between the backfill and
the apply must not consume those entries under the declaration that still
retires the attribute. Every CDC transaction that marks entries flushed (a
flush's publication, an init's handoff) therefore checks the fence first
(`cdcv2.Config.Fence`). The marks are refused while the schema is frozen, and
refused from a run that loaded a generation below the writer floor, even when
that run's `RequireUnchanged` check passed before the apply. The check is
never absent. The V2 writer refuses to flush or init without one
(`cdcv2.ErrNoFence`). A run must be able to name the schema registry table the
state lives beside, from `CDCConfig.SchemaRegistryTable` or from the gated
registry it was loaded through, or it is refused before any I/O
(`cdc.ErrSchemaRegistryTableRequired`). A caller-supplied registry that is not
the generation gate's cannot say which generation it loaded, so a run on one
flushes a schema only while no promotion of it is frozen or has activated
(`TestAPublicFlushOnACallerRegistryNeverConsumesAPromotionsRepublishWork`). A
flush that starts while the schema is frozen skips it before staging anything
(`TestWiredFlushLeavesAFencedSchemasEntriesDirty`,
`TestPromotionRepublishWorkSurvivesAFlushBeforeTheApply`)
(`TestPromotionRepairRepublishesARowFlushedFromANullColumn`,
`TestPromotionBackfillRepublishesARowFlushedWhileItsAttributeWasRetired`). A
cleanup that only deletes records the column holds changes no read and queues
nothing. `Get`, `Query` on the PostgreSQL route and on the DuckDB route, and
equality and `is_null` filters on the promoted attributes answer alike before
the flush, after it, after a compaction to base, after the cleanup, and after
a write under the new declaration
(`TestPromotionBackfillAnswersAlikeOnEveryRouteAndTier`).

**System columns.** Binding an EAV-only attribute to a system column is
refused by `apply-schema` and `backfill-promotion`. A system column holds a
value the writer sets itself, so no backfill can move the attribute's records
into it, and once the binding was active every route would read the system
value instead. A ledger that recorded such a binding earlier keeps the records,
which no route serves. `validate-schema-consistency` reports each row under
`eav_data records of attributes bound to a system column`. The cleanup lists
them and leaves the generation unverified until a person decides them.

**Upgrading past a promotion.** A deployment that promoted before #742 can
hold records of a bound attribute that its column does not hold. The earlier
release served them where the column was NULL. Under this release they would
read as absent, and the first update of the row would delete them. So no
data-plane process of this release (server, Lambda, `cdc-flush`, `cdc-init`)
starts on a generation that binds an attribute unless that generation is
marked verified in `<registry>_promotion_state` (`schemaledger.ErrUnverified`).
init-db and `baseline-schema` mark the generation they record when no such
record exists. `apply-schema` marks a generation it records from a verified
one. The mark covers every entry of the generation bound to a column, retired
ones included (`schemaledger.VerificationScope`). A later generation can
declare a retired entry again with the same binding, with no promotion and
under the inherited mark, so its records must have been judged already. Left
out is a retired entry the ownership rule keeps retired forever: a sharer, or
one under a sharer's name, whose column may hold another attribute's values
(`TestUpgradeRepairCoversARetiredBoundAttributeBeforeItIsDeclaredAgain`,
`TestUpgradeRepairOfARetiredBoundAttributeSurvivesItsReactivation`). A
deployment upgraded from an earlier release has no mark, so the upgrade is:

1. Run this release's init-db, which creates the promotion state table.
2. Keep the earlier release running, and run this release's
   `backfill-promotion --cleanup --adopt-retained`. It writes each record
   behind a NULL column into the column, queues the row for the next flush,
   and deletes the record. Its pages take the writers' row locks, so it runs
   beside the earlier release's writers on the bound declaration. A run that
   keeps no record marks the active generation verified. A record beside a
   column that holds another value, a record the column cannot hold, or a
   record of a system column alias is kept and listed, and the generation
   stays unverified until a person decides each row (an update or an `Unset`
   through the API replaces it).
3. Start this release.

A repair that fails midway leaves the generation unverified. The rows it had
not reached keep their records and NULL columns, so the earlier release still
reads them, and a re-run continues
(`TestUpgradeGatesStartupUntilARepairVerifiesTheRetainedRecords`).
**Limit: earlier-release writers during the repair.** The repair runs while
the earlier release keeps serving, and an earlier-release process checks
neither the fence nor the verification mark. A process of it that is still on
a declaration older than the promotion (one started before that promotion was
applied, and never restarted) writes eav_data records for the attribute. It
can write one after the repair scanned the row, or after the mark. Nothing in
this release can stop such a process. Before running the repair, restart every
earlier-release process once: the earlier release's gate starts a process only
on the active, bound declaration, and a process on that declaration writes the
column, not a record. This step is a precondition the tools cannot verify
(tracked in the pull request for a decision).

`validate-schema-consistency` reports every such record before the upgrade,
under `eav_data records of column-bound attributes that their column does not
hold`, one line per row (the first 20 of each kind per attribute).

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

   A schema whose bound attributes hold no `eav_data` record their column
   does not hold is recorded verified (#742). One that holds such a record,
   left by a promotion from before the ledger, is recorded unverified, and
   the release refuses to start on it until `backfill-promotion --cleanup
   --adopt-retained` repairs it (see
   [EAV-to-bound promotion](#eav-to-bound-promotion-742), "Upgrading past a
   promotion").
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

   The `eav_data` rules cover a column-bound attribute too. An EAV-to-bound
   promotion leaves the rows written before it in `eav_data`. The whole-row
   read decoded them under the declared type until #742. Today the backfill
   and `--adopt-retained` move them into the column by the same rules, so
   the baseline still holds them to those rules.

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
