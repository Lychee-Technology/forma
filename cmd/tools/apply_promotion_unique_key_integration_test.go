package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/factory"
)

// TestAPromotedKeyedAttributeNeedsItsKeyBuiltAgain: a unique key over an
// EAV-only attribute is built from the attribute's eav_data values, and the
// key records the storage it was built from (#651). A promotion changes that
// storage without changing a value, and it does not touch the key tables. So
// the promoted declaration does not start until build-unique-keys has
// derived the key again from the column, and then enforces it over the rows
// written before the promotion.
func TestAPromotedKeyedAttributeNeedsItsKeyBuiltAgain(t *testing.T) {
	tg := newInitDBTarget(t)
	const schema = "account"
	tg.writeKeyedSchema(t, schema)
	if out, err := tg.run(t); err != nil {
		t.Fatalf("init-db: %v\n%s", err, out)
	}
	start := func() (forma.EntityManager, error) {
		registry, err := factory.NewFileSchemaRegistry(tg.pool, tg.opts.schemaTable, tg.opts.schemaDir)
		if err != nil {
			return nil, err
		}
		config := forma.DefaultConfig(registry)
		config.Database.TableNames = forma.TableNames{
			SchemaRegistry: tg.opts.schemaTable, EAVData: tg.opts.eavTable, EntityMain: tg.opts.entityMain, ChangeLog: tg.opts.changeLog,
		}
		config.Entity.SchemaDirectory = tg.opts.schemaDir
		return factory.NewEntityManagerWithConfig(config, tg.pool)
	}
	create := func(em forma.EntityManager, handle string) error {
		_, err := em.Create(context.Background(), &forma.EntityOperation{
			EntityIdentifier: forma.EntityIdentifier{SchemaName: schema}, Data: map[string]any{"handle": handle},
		})
		return err
	}
	before, err := start()
	if err != nil {
		t.Fatalf("start on the EAV-only declaration: %v", err)
	}
	t.Cleanup(func() { _ = before.Close() })
	if err := create(before, "acme"); err != nil {
		t.Fatalf("create under the EAV-only declaration: %v", err)
	}

	bound, err := json.Marshal(map[string]any{"handle": map[string]any{
		"attributeID": 1, "valueType": "text", "column_binding": map[string]any{"col_name": "text_01"},
	}})
	if err != nil {
		t.Fatalf("marshal the promoted attributes: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tg.opts.schemaDir, schema+"_attributes.json"), bound, 0o600); err != nil {
		t.Fatalf("write the promoted attributes: %v", err)
	}
	var out bytes.Buffer
	err = applyPromotion(context.Background(), tg.pool, promotionOptions{
		ledgerToolOptions: ledgerToolOptions{schemaTable: tg.opts.schemaTable, schemaDir: tg.opts.schemaDir, schema: schema, entityMain: tg.opts.entityMain},
		eavTable:          tg.opts.eavTable, changeLog: tg.opts.changeLog, engine: forma.EnginePostgreSQL, pageSize: 2,
	}, &out)
	if err != nil || !strings.Contains(out.String(), "moved 1 value(s)") {
		t.Fatalf("apply-promotion: %v\n%s", err, out.String())
	}

	if _, err := start(); err == nil || !strings.Contains(err.Error(), "build-unique-keys --schema account --key handle") {
		t.Fatalf("start on the promoted declaration = %v, want it refused naming build-unique-keys", err)
	}
	if report, err := tg.buildKeys(t, schema, false); err != nil {
		t.Fatalf("build-unique-keys: %v\n%s", err, report)
	}
	after, err := start()
	if err != nil {
		t.Fatalf("start once the key is built again: %v", err)
	}
	t.Cleanup(func() { _ = after.Close() })
	if err := create(after, "acme"); err == nil || !strings.Contains(err.Error(), "handle") {
		t.Fatalf("a second acme = %v, want the key built from the column to refuse it", err)
	}
	if err := create(after, "other"); err != nil {
		t.Fatalf("a new handle: %v", err)
	}
}
