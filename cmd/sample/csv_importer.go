package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"go.uber.org/zap"
)

// ImportError represents an error that occurred while importing a single CSV row.
type ImportError struct {
	RowNumber  int    // 1-based including the header, or zero for an uncorrelated failure
	CSVColumn  string // CSV column name that caused the error
	SchemaPath string // Target schema path
	RawValue   string // Original CSV value
	Reason     string // Error description
}

func (e *ImportError) Error() string {
	if e.RowNumber == 0 {
		return e.Reason
	}
	return fmt.Sprintf("row %d, column %q -> path %q: value %q - %s",
		e.RowNumber, e.CSVColumn, e.SchemaPath, e.RawValue, e.Reason)
}

// ImportResult contains the results of a CSV import operation.
type ImportResult struct {
	TotalRows    int            // Total number of data rows in CSV (excluding header)
	SuccessCount int            // Number of successfully imported rows
	FailedCount  int            // Number of failed rows
	Errors       []*ImportError // Detailed error information for failed rows
	Duration     time.Duration  // Total import duration
}

// Summary returns a human-readable summary of the import result.
func (r *ImportResult) Summary() string {
	return fmt.Sprintf("Import completed: %d/%d rows successful, %d failed, duration: %v",
		r.SuccessCount, r.TotalRows, r.FailedCount, r.Duration)
}

// CSVImporter handles importing CSV data into a schema using the EntityManager.
type CSVImporter struct {
	entityManager forma.EntityBatchCreator
	mapper        CSVToSchemaMapper
	batchSize     int
	logger        *zap.SugaredLogger
}

// NewCSVImporter creates a new CSVImporter.
// batchSize determines how many records are batched together for insertion.
// If batchSize <= 0, defaults to 100.
func NewCSVImporter(entityManager forma.EntityBatchCreator, mapper CSVToSchemaMapper, batchSize int) *CSVImporter {
	if batchSize <= 0 {
		batchSize = 100
	}
	return &CSVImporter{
		entityManager: entityManager,
		mapper:        mapper,
		batchSize:     batchSize,
		logger:        zap.S().Named("CSVImporter"),
	}
}

// SetLogger sets a custom logger for the importer.
func (i *CSVImporter) SetLogger(logger *zap.SugaredLogger) {
	if logger == nil {
		i.logger = zap.S().Named("CSVImporter")
		return
	}
	i.logger = logger
}

// ImportFromFile imports CSV data from a file.
func (i *CSVImporter) ImportFromFile(ctx context.Context, filePath string) (*ImportResult, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open CSV file: %w", err)
	}
	defer file.Close()

	return i.ImportFromReader(ctx, file)
}

// ImportFromReader imports CSV data from an io.Reader.
func (i *CSVImporter) ImportFromReader(ctx context.Context, reader io.Reader) (*ImportResult, error) {
	return i.ImportFromReaderWithOptions(ctx, reader, DefaultImportOptions())
}

// processBatch processes a batch of entity operations and returns the number of successful operations.
func (i *CSVImporter) processBatch(ctx context.Context, batch []forma.EntityOperation, rows map[uuid.UUID]int) (int, []*ImportError) {
	batchOp := &forma.BatchOperation{
		Operations: batch,
		Atomic:     false, // Non-atomic to allow partial success
	}

	batchResult, err := i.entityManager.BatchCreate(ctx, batchOp)
	if err != nil {
		// If batch creation fails entirely, log error and return 0 success
		i.logger.Errorf("batch creation failed: %v", err)
		errors := make([]*ImportError, len(batch))
		for idx, op := range batch {
			errors[idx] = &ImportError{
				RowNumber: rows[op.RowID],
				Reason:    fmt.Sprintf("batch creation failed: %v", err),
			}
		}
		return 0, errors
	}

	// Log individual failures from batch result
	errors := make([]*ImportError, 0, len(batchResult.Failed))
	for _, opErr := range batchResult.Failed {
		reason := fmt.Sprintf("%s: %s", opErr.Code, opErr.Error)
		if opErr.ErrorID != "" {
			reason += fmt.Sprintf(" (error_id: %s)", opErr.ErrorID)
		}
		row, ok := rows[opErr.Operation.RowID]
		if !ok {
			reason = "cannot correlate batch failure to a CSV row: " + reason
		}
		importErr := &ImportError{RowNumber: row, Reason: reason}
		i.logger.Error(importErr.Error())
		errors = append(errors, importErr)
	}

	return len(batchResult.Successful), errors
}

// ImportOptions provides additional configuration for import operations.
type ImportOptions struct {
	// SkipHeader indicates whether to skip the first row (default: false, first row is header)
	SkipHeader bool
	// Delimiter is the CSV field delimiter (default: comma)
	Delimiter rune
	// Comment is the character that starts a comment line (default: none)
	Comment rune
	// LazyQuotes allows lazy quotes in CSV parsing
	LazyQuotes bool
}

// DefaultImportOptions returns the default import options.
func DefaultImportOptions() ImportOptions {
	return ImportOptions{
		SkipHeader: false,
		Delimiter:  ',',
		Comment:    0,
		LazyQuotes: false,
	}
}

// ImportFromReaderWithOptions imports CSV data with custom options.
func (i *CSVImporter) ImportFromReaderWithOptions(ctx context.Context, reader io.Reader, opts ImportOptions) (*ImportResult, error) {
	startTime := time.Now()

	csvReader := csv.NewReader(reader)
	csvReader.TrimLeadingSpace = true
	csvReader.Comma = opts.Delimiter
	csvReader.Comment = opts.Comment
	csvReader.LazyQuotes = opts.LazyQuotes

	// Read header row
	header, err := csvReader.Read()
	if err != nil {
		return nil, fmt.Errorf("failed to read CSV header: %w", err)
	}

	result := &ImportResult{
		Errors: make([]*ImportError, 0),
	}

	schemaName := i.mapper.SchemaName()
	batch := make([]forma.EntityOperation, 0, i.batchSize)
	// Only mapped records enter the batch, so their CSV row numbers can have gaps.
	rows := make(map[uuid.UUID]int, i.batchSize)
	flush := func() {
		successCount, batchErrors := i.processBatch(ctx, batch, rows)
		result.SuccessCount += successCount
		result.FailedCount += len(batch) - successCount
		result.Errors = append(result.Errors, batchErrors...)
		batch = batch[:0]
		clear(rows)
	}

	rowNum := 1 // Header is row 1

	for {
		rowNum++
		record, err := csvReader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			i.logger.Errorf("row %d: CSV parsing error: %v", rowNum, err)
			result.FailedCount++
			result.Errors = append(result.Errors, &ImportError{
				RowNumber: rowNum,
				Reason:    fmt.Sprintf("CSV parsing error: %v", err),
			})
			continue
		}

		result.TotalRows++

		csvRecord := make(map[string]string)
		for idx, col := range header {
			if idx < len(record) {
				csvRecord[col] = record[idx]
			}
		}

		attributes, err := i.mapper.MapRecord(csvRecord)
		if err != nil {
			result.Errors = append(result.Errors, i.reportMappingFailure(rowNum, err))
			result.FailedCount++
			continue
		}

		rowID := uuid.Must(uuid.NewV7())
		rows[rowID] = rowNum
		batch = append(batch, forma.EntityOperation{
			EntityIdentifier: forma.EntityIdentifier{
				SchemaName: schemaName,
				RowID:      rowID,
			},
			Type: forma.OperationCreate,
			Data: attributes,
		})

		if len(batch) >= i.batchSize {
			flush()
		}
	}

	if len(batch) > 0 {
		flush()
	}

	result.Duration = time.Since(startTime)
	i.logger.Infof("%s", result.Summary())

	return result, nil
}

func (i *CSVImporter) reportMappingFailure(row int, err error) *ImportError {
	failure := &ImportError{RowNumber: row}
	if mappingErr, ok := err.(*MappingError); ok {
		failure.CSVColumn = mappingErr.CSVColumn
		failure.SchemaPath = mappingErr.SchemaPath
		failure.RawValue = mappingErr.RawValue
		failure.Reason = mappingErr.Reason
		i.logger.Error(failure.Error())
	} else {
		failure.Reason = err.Error()
		i.logger.Errorf("row %d: mapping error: %v", row, err)
	}
	return failure
}
