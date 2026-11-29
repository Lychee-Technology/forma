package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// fencePromotions raises the write fence of every schema a target belongs
// to, and waits until each write that began before it has ended
// (promotionstate): no writer then changes a row of the schema until
// apply-schema activates the promotion or --release lowers the fence. A
// schema already fenced keeps the time it was fenced at. It answers each
// schema's freeze, which the pass records itself complete under
// (markBackfilled).
func fencePromotions(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, engine forma.DatabaseEngine,
	targets []eavpromote.Target, out io.Writer) (map[int16]int64, error) {
	seqs := make(map[int16]int64)
	for _, t := range targets {
		if _, seen := seqs[t.SchemaID]; seen {
			continue
		}
		seq, err := promotionstate.Freeze(ctx, pool, engine, opts.schemaTable, t.SchemaID)
		if err != nil {
			return nil, fmt.Errorf("fence the writers of schema %s: %w", t.SchemaName, err)
		}
		seqs[t.SchemaID] = seq
		left, _, err := promotionstate.Remaining(ctx, pool, opts.schemaTable, t.SchemaID)
		if err != nil {
			return nil, fmt.Errorf("read the write fence of schema %s: %w", t.SchemaName, err)
		}
		fmt.Fprintf(out, "Fenced the writers of schema %s (id %d): every write of it is refused until apply-schema activates the "+
			"promotion or backfill-promotion --release lowers the fence\n", t.SchemaName, t.SchemaID)
		if left > 0 {
			fmt.Fprintf(out, "  waiting %s for writes that began before the fence to end\n", left.Round(time.Second))
		}
		if err := promotionstate.WaitDrained(ctx, pool, opts.schemaTable, t.SchemaID); err != nil {
			return nil, fmt.Errorf("fence the writers of schema %s: %w", t.SchemaName, err)
		}
	}
	return seqs, nil
}

// markBackfilled records that a pass judged and wrote every row of t's
// schema's pending promotions, covered, under freeze seq, which apply-schema
// requires of the freeze it activates under, for the very promotions it
// activates (promotionstate.Armed). It fails when the fence was lowered
// during the pass.
func markBackfilled(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, t eavpromote.Target, seq int64,
	covered []eavpromote.Target) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin the record of the backfill pass of schema %s: %w", t.SchemaName, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := promotionstate.MarkBackfilled(ctx, tx, opts.schemaTable, t.SchemaID, seq, eavpromote.PassKey(covered)); err != nil {
		return fmt.Errorf("schema %s: %w; run backfill-promotion again", t.SchemaName, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit the record of the backfill pass of schema %s: %w", t.SchemaName, err)
	}
	return nil
}

// releasePromotions lowers the write fence of every selected schema,
// activating nothing: the active generation stays as it was, and so does
// every column the backfill wrote, which a process on it does not read.
func releasePromotions(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, out io.Writer) error {
	schemas, err := selectRegisteredSchemas(ctx, pool, opts)
	if err != nil {
		return err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin the release: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var released []registeredSchema
	for _, s := range schemas {
		lowered, err := promotionstate.Release(ctx, tx, opts.schemaTable, s.id)
		if err != nil {
			return err
		}
		if lowered {
			released = append(released, s)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit the release: %w", err)
	}
	for _, s := range released {
		fmt.Fprintf(out, "Lowered the write fence of schema %s (id %d); its active generation is unchanged\n", s.name, s.id)
	}
	if len(released) == 0 {
		fmt.Fprintln(out, "No selected schema is fenced; nothing to release.")
	}
	return nil
}

// markVerified marks active verified for schema s once a cleanup kept no
// record its column does not hold, provided active is still the schema's
// active generation: an apply meanwhile may have recorded one the cleanup
// did not judge.
func markVerified(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, s registeredSchema,
	active schemaledger.Generation, out io.Writer) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin the verification of schema %s: %w", s.name, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	current, ok, err := schemaledger.ReadPointer(ctx, tx, opts.schemaTable, s.id)
	if err != nil {
		return fmt.Errorf("read the active generation of schema %s: %w", s.name, err)
	}
	if !ok || current != active.Number {
		return fmt.Errorf("schema %s: generation %d was cleaned up, but the active generation is now %d; run backfill-promotion --cleanup again",
			s.name, active.Number, current)
	}
	if err := promotionstate.MarkVerified(ctx, tx, opts.schemaTable, s.id, active.Number); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit the verification of schema %s: %w", s.name, err)
	}
	fmt.Fprintf(out, "Schema %s (id %d): generation %d is verified free of eav_data records its bound columns do not hold\n",
		s.name, s.id, active.Number)
	return nil
}
