# Storage model spike (#956)

Evidence for the decision in #956: keep the hybrid `entity_main` + `eav_data` storage,
or move to canonical EAV or a JSONB document with projected columns. This directory is
a measurement harness and its results. No production package imports it and it can be
deleted as a whole.

Read in this order:

1. `recommendation.md`: the conclusion against the gates of #956, and what stays open.
2. `matrix.md`: every measured number (generated).
3. `oracle-results.md`, `dsql-budget.md`, `code-map.md`: correctness, DSQL limits, and
   the code each candidate would delete or add.
4. `protocol.md`: method, written before the measurements; `dsql-facts.md` and
   `inventory.md`: the source facts.

Raw data: `results/correctness.json` and one JSON file per measured cell in
`results/cells/`. Repetition 1 of each cell includes the SQL the candidate sent.

## Reproducing

Needs Docker and about 40 GB of free disk for the 1M cells. From the repository root:

```bash
benchmarks/architecture/storage-models/run.sh            # everything; resumes where it stopped
benchmarks/architecture/storage-models/run.sh core100k   # one stage
build/storage-models report                              # regenerate matrix.md
```

One cell by hand:

```bash
build/storage-models bench -tools build/forma-tools -n 100000 -attrs 50 -reps 1 -candidates C \
  -out /tmp/storage-models
```

The harness starts a PostgreSQL container named `forma-spike-956` on host port 15456 (`-port`) and
removes it after each cell. Absolute numbers depend on the host (`protocol.md`); the
per-operation row, statement and WAL counts do not.
