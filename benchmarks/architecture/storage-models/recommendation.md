# Recommendation (DEC-COMP-08, #956)

Status: proposed, for a maintainer Go/No-Go. Written after the measurements; the method
and gates were fixed beforehand in `protocol.md` and were not changed. All 195 planned
cells ran, none was dropped, and none reported an oracle mismatch. 10M entities and
Aurora DSQL were not measured.

## Conclusion

- **Canonical EAV (B): do not pursue.** It fails the regression gate and its one
  measured advantage does not need a change of authority.
- **JSONB document with projected columns (C): INCONCLUSIVE.** It is the only candidate
  with a material advantage, and a large one, on local PostgreSQL. It cannot be
  recommended yet for two reasons that this spike could not close: its DSQL behaviour is
  unverified, and it regresses filters on undeclared attributes well beyond 15%, which
  the gate reserves for explicit maintainer acceptance.
- **Hybrid (A): retain for now**, with #954, #955 and #742 proceeding as scoped. Two
  improvements found here are independent of the storage decision and are listed under
  follow-ups.

## Evidence against the gates

Figures are p95 relative to the hybrid slice (A-slice), median of three repetitions, at
8 bound attributes and density 0.5. "100k" and "1M" are entity counts.

### Correctness (mandatory)

Met by A, B and C in the sense of the gate: no unexplained mismatch. The explained ones
differ in kind (`oracle-results.md`). A can return a stale value on a point read with no
way to rebuild (#954). B and C can return a wrong row from an indexed query if a
projection drifts; both detect and repair it mechanically.

### B, canonical EAV

| | 100k, 50 attributes | 1M, 50 attributes |
|---|---|---|
| Storage | +27% | +27% |
| Create | +88% | 85 ms against 4.2 ms |
| Update of 20 attributes | +32% | 131 ms against 8.7 ms |
| Indexed equality with sort | +22% | +33%, within B's spread |
| Update of 1 attribute | −30% to −44% | not separable from noise |
| Projection rebuild | 2.6 s | 164 s |

Create and wide updates regress past 15% at every size measured, and storage grows.
The gain on small updates comes from writing only the changed attributes, where
production deletes and reinserts every unbound value. That is a write-path change
available to A (about `2 + 2c` rows for `c` changed unbound attributes, not measured).
What remains in B's favour is the authority argument: promotion no longer moves data.
C offers the same argument without the costs.

### C, JSONB document with projected columns

| | 100k, 50 attributes | 1M, 50 attributes |
|---|---|---|
| Storage | −63% | −63% |
| Point read | −75% | −77% |
| Indexed equality with sort | −49% | −17% |
| Indexed equality and range with sort | −8% | −10% |
| Create | −38% | −72% |
| Update of 1 to 20 attributes | −59% to −62% | −61% to −91% |
| Rows modified per update | 2 against 50 | 2 against 50 |
| Export of all entities | +5% | −21% |
| Promote one attribute | +22% | +17% |
| Filter on a bound and an undeclared attribute | ×4.6 | ×20 |
| Range and sort on an undeclared attribute | ×2.4 | ×1.9 |
| Two undeclared attributes, one unselective | ×2.1 | −21% |

Material advantage: met several times over. The storage and row-count figures are
structural and do not depend on the host.

Regression gate: not met without an exception. The three last rows are queries that A
serves from the generic `eav_data` value indexes and C serves by scanning the schema's
documents. Where the undeclared filter is selective, C is 5 to 20 times slower and the
gap grows linearly with the number of entities. Where it is not selective, the scan
wins at 1M. Promotion of an attribute is 17 to 22% slower, as a full-table update of a
wider row. Whether undeclared-attribute filtering at index speed is a guarantee Forma
owes its callers is a product decision this spike cannot make.

Caveats on C's advantage:

- **The 1M write figures overstate it.** At 1M the hybrid dataset is 5.3 GB (9.8 GB at
  100 attributes) against 16 GB of RAM shared with the page cache, on spinning disks;
  C's is 2.0 GB. A's and B's write latencies at 1M have spreads of up to 500% between
  repetitions, the signature of cache misses, while C's stay within 10%. Smaller storage
  causing fewer misses is a real effect of the model, but its size here is a property of
  this host. The 100k figures, where everything fits in memory, are the safer estimate
  of the CPU-side gain.
- **Durable commit hides most of the write gain.** With `synchronous_commit=on` a
  one-attribute update takes 17.4 ms in A and 15.8 ms in C: the commit dominates.
- **A's update cost is partly self-inflicted** (see B above). Against a hybrid model
  with per-attribute updates, C's advantage on updates would be smaller; its advantage
  on storage, point reads and creates would not change.
- **Every update rewrites the document**, so bytes per update grow with the entity.
  At 100 attributes C already logs twice B's bytes for a one-attribute change, and a
  document is capped at 1 MiB on DSQL (`dsql-budget.md`).

DSQL gate: unresolved, so by the rule in #956 the result for C is INCONCLUSIVE. AWS
documents `jsonb` as a storable type, which is all C needs to exist. Not documented:
how a document rewrite is charged against the 10 MiB transaction limit, its read and
write latency, and its conflict behaviour (`dsql-facts.md`, gates 3, 4 and 6).

### C-expr

Removes more than any other candidate, including the slot table and the projection
itself, and has no second copy to drift. Slower than C on the declared-index queries
measured (+16% on equality and range at 100k). Blocked on whether DSQL can index a
`jsonb` expression, which AWS does not document (gate 1). Not a candidate until then.

## Limits of this evidence

- One host, with slow storage; `synchronous_commit` and `full_page_writes` off
  (`protocol.md`). Absolute latencies do not transfer. Row, statement and WAL counts do.
- B, C and the hybrid baseline are hand-written slices. The real path (A-prod) adds
  roughly 10 to 40% to A-slice's point-read and write latency at 100k, and a real B or C
  would carry the same validation layer. A-prod's repetitions at 50 attributes were
  disturbed by other load on the host (spread about 50%).
- The "indexed equality and range" query matches a large share of the schema and is
  dominated in every model by counting and sorting the matches. It dominates the
  16-client mix at 1M, which therefore says little.
- At 1M and 20 attributes B is 46% faster than A on that query, outside the spread.
  This was not investigated.
- Not prototyped: the federated hot leg, Forma's own CDC exporter, claim groups,
  `mutate_where`, migration of existing data.
- No conflict or retry rate: the PostgreSQL path serialises writers per row.

## Follow-ups, if the maintainer agrees (none has been filed)

1. Under #817, answer live gates 1 to 4 and 6 of `dsql-facts.md` on a real cluster.
   This is the only thing that can move C from INCONCLUSIVE.
2. Decide whether index-speed filtering on undeclared attributes is part of Forma's
   contract. If it is, C needs a design for it before it can pass.
3. Independent of the decision: make the EAV side of an update per-attribute. It
   removes most of A's row cost per update (50 rows to about 4 at 50 attributes) and
   raises the DSQL batch ceiling for updates accordingly.
4. Independent of the decision: the paged query sends `LIMIT` and `OFFSET` as
   parameters, and the generic plan PostgreSQL then caches joins the page to a
   sequential scan of `entity_main`. On 20k entities one such query took 19.7 ms under
   the generic plan; at 100k the same query through the real path has a p95 of 15.6 ms
   against 3.6 ms for equivalent SQL with a literal limit.
5. Do not start a canonical-EAV migration.
