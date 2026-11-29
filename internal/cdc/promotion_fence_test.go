package cdc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/lychee-technology/forma"
)

// tabledRegistry is a registry gated against the schema registry table it
// names, as the generation gate's registry is.
type tabledRegistry struct {
	stubSchemaRegistry
	table string
}

func (r tabledRegistry) SchemaRegistryTable() string { return r.table }

// TestPromotionFenceIsNeverAbsent (R3-F1): a run's marks always check the
// promotion state. The table comes from the run's configuration or from the
// registry the generation gate loaded. A run that has neither, such as one
// on a caller-supplied registry with a zero SchemaRegistryTable, is refused
// rather than given no fence, and so is one whose configuration names
// another table than its registry was gated against.
func TestPromotionFenceIsNeverAbsent(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg      CDCConfig
		registry forma.SchemaRegistry
		want     string
	}{
		"named by the configuration":   {cfg: CDCConfig{SchemaRegistryTable: "reg"}, registry: stubSchemaRegistry{}, want: "reg"},
		"named by the gated registry":  {registry: tabledRegistry{table: "gated"}, want: "gated"},
		"named alike by both":          {cfg: CDCConfig{SchemaRegistryTable: "gated"}, registry: tabledRegistry{table: "gated"}, want: "gated"},
		"named by neither":             {registry: stubSchemaRegistry{}},
		"named by a registry as empty": {registry: tabledRegistry{}},
		"named differently":            {cfg: CDCConfig{SchemaRegistryTable: "reg"}, registry: tabledRegistry{table: "gated"}},
	} {
		t.Run(name, func(t *testing.T) {
			table, err := fenceTable(tc.cfg, tc.registry)
			fence, fenceErr := promotionFence(tc.cfg, tc.registry)
			if tc.want == "" {
				require.ErrorIs(t, err, ErrSchemaRegistryTableRequired)
				require.ErrorIs(t, fenceErr, ErrSchemaRegistryTableRequired)
				require.Nil(t, fence)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, table)
			require.NoError(t, fenceErr)
			require.NotNil(t, fence, "a run that names its state table is fenced")
		})
	}
}

// TestWritersRefuseARunWithoutItsPromotionFenceBeforeAnyIO (R3-F1): both
// flush entry points and init refuse a run on a registry that names no
// schema registry table, with none configured, before any S3, PostgreSQL
// or DuckDB I/O. Init takes the table it lists its schemas in.
func TestWritersRefuseARunWithoutItsPromotionFenceBeforeAnyIO(t *testing.T) {
	entrypoints := map[string]func(CDCConfig, S3Client) error{
		"RunOnce": func(cfg CDCConfig, client S3Client) error {
			_, err := RunOnce(context.Background(), cfg, client, false, zap.NewNop(), &stubSchemaRegistry{})
			return err
		},
		"Runner.RunOnce": func(cfg CDCConfig, client S3Client) error {
			r := NewRunner(zap.NewNop())
			defer func() { _ = r.Close() }()
			_, err := r.RunOnce(context.Background(), cfg, client, false, &stubSchemaRegistry{})
			return err
		},
		"RunInit": func(cfg CDCConfig, client S3Client) error {
			_, err := RunInit(context.Background(), InitOptions{Config: cfg, S3Client: client, SchemaRegistry: &stubSchemaRegistry{}})
			return err
		},
		"RunInit naming another table": func(cfg CDCConfig, client S3Client) error {
			cfg.SchemaRegistryTable = "reg"
			_, err := RunInit(context.Background(), InitOptions{Config: cfg, S3Client: client, SchemaRegistryTable: "other",
				SchemaRegistry: &stubSchemaRegistry{}})
			return err
		},
	}
	for entry, run := range entrypoints {
		t.Run(entry, func(t *testing.T) {
			client := &countingS3{}
			cfg := CDCConfig{S3Bucket: "bucket", S3Prefix: "data", PGHost: "unreachable.invalid", PGPort: 1, RegistryEpochs: noEpochs}
			require.ErrorIs(t, run(cfg, client), ErrSchemaRegistryTableRequired)
			require.Zero(t, client.calls.Load(), "%s made S3 calls before refusing the run", entry)
		})
	}
	opts := normalizeInitOptions(InitOptions{SchemaRegistryTable: "reg"})
	require.Equal(t, "reg", opts.Config.SchemaRegistryTable, "init checks the state beside the table it lists its schemas in")
}
