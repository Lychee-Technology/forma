package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
)

type batchCreateFunc func(*forma.BatchOperation) (*forma.BatchResult, error)

func (f batchCreateFunc) BatchCreate(_ context.Context, req *forma.BatchOperation) (*forma.BatchResult, error) {
	return f(req)
}

// Leave out the sample mapper's createdAt so identical records have identical payloads.
type sampleMapper struct{}

func (sampleMapper) SchemaName() string       { return "visit" }
func (sampleMapper) Mappings() []FieldMapping { return nil }
func (sampleMapper) MapRecord(record map[string]string) (map[string]any, error) {
	if record["name"] == "bad" {
		return nil, &MappingError{CSVColumn: "name", Reason: "invalid name"}
	}
	return map[string]any{"name": record["name"]}, nil
}

func TestCSVImporterBatchFailures(t *testing.T) {
	for _, mode := range []string{"default", "options"} {
		t.Run(mode, func(t *testing.T) {
			read := func(t *testing.T, create batchCreateFunc, csv string) *ImportResult {
				t.Helper()
				importer := NewCSVImporter(create, sampleMapper{}, 3)
				var result *ImportResult
				var err error
				if mode == "options" {
					input := strings.NewReader(strings.ReplaceAll(csv, ",", ";"))
					result, err = importer.ImportFromReaderWithOptions(t.Context(), input, ImportOptions{Delimiter: ';'})
				} else {
					result, err = importer.ImportFromReader(t.Context(), strings.NewReader(csv))
				}
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			t.Run("mixed full and partial batches", func(t *testing.T) {
				seen := make(map[uuid.UUID]bool)
				create := func(req *forma.BatchOperation) (*forma.BatchResult, error) {
					result := &forma.BatchResult{}
					for _, op := range req.Operations {
						if op.RowID.Version() != 7 || seen[op.RowID] {
							t.Errorf("expected a fresh UUIDv7, got %s", op.RowID)
						}
						seen[op.RowID] = true
						if op.Data["name"] == "ok" {
							result.Successful = append(result.Successful, &forma.DataRecord{})
						} else {
							result.Failed = append(result.Failed, forma.OperationError{
								Operation: op, Code: "CREATE_FAILED", Error: "rejected", ErrorID: "trace-1",
							})
						}
					}
					return result, nil
				}
				result := read(t, create, "id,name\n1,ok\n2,ok\n3,bad\n4,fail\n4,fail\n")
				checkImportRows(t, result, 2, []int{4, 5, 6})
				if result.Errors[0].CSVColumn != "name" || !strings.Contains(result.Errors[1].Error(), "trace-1") {
					t.Errorf("missing mapping or insert detail: %v", result.Errors)
				}
			})
			t.Run("identical payloads returned out of order", func(t *testing.T) {
				create := func(req *forma.BatchOperation) (*forma.BatchResult, error) {
					return &forma.BatchResult{Failed: []forma.OperationError{
						{Operation: req.Operations[1], Code: "CREATE_FAILED", Error: "second"},
						{Operation: req.Operations[0], Code: "CREATE_FAILED", Error: "first"},
					}}, nil
				}
				result := read(t, create, "id,name\n1,fail\n1,fail\n")
				checkImportRows(t, result, 0, []int{3, 2})
				if got := result.Errors[0].Reason; got != "CREATE_FAILED: second" {
					t.Errorf("expected failure text without an empty error ID, got %q", got)
				}
			})
			t.Run("whole batch with skipped row", func(t *testing.T) {
				create := func(*forma.BatchOperation) (*forma.BatchResult, error) {
					return nil, errors.New("batch refused")
				}
				result := read(t, create, "id,name\n1,ok\n2,bad\n3,ok\n4,ok\n5,ok\n")
				checkImportRows(t, result, 0, []int{3, 2, 4, 5, 6})
			})
			t.Run("unknown row ID", func(t *testing.T) {
				create := func(req *forma.BatchOperation) (*forma.BatchResult, error) {
					op := req.Operations[0]
					op.RowID = uuid.New()
					return &forma.BatchResult{Failed: []forma.OperationError{{Operation: op, Error: "rejected"}}}, nil
				}
				result := read(t, create, "id,name\n1,fail\n")
				checkImportRows(t, result, 0, []int{0})
				msg := result.Errors[0].Error()
				if !strings.Contains(msg, "correlat") || strings.Contains(msg, "row 0") || strings.Contains(msg, "error_id") {
					t.Errorf("expected a correlation failure without a row number or empty error ID, got %q", msg)
				}
			})
		})
	}
}

func checkImportRows(t *testing.T, result *ImportResult, success int, want []int) {
	t.Helper()
	var got []int
	for _, failure := range result.Errors {
		got = append(got, failure.RowNumber)
	}
	if !slices.Equal(got, want) || result.SuccessCount != success || result.FailedCount != len(want) {
		t.Fatalf("%s, failed rows %v, want %d successes and rows %v", result.Summary(), got, success, want)
	}
}
