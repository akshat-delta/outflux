package columnmapper

import (
	"fmt"
	"log"
	"strings"

	"github.com/timescale/outflux/internal/idrf"
	"github.com/timescale/outflux/internal/utils"
)

// Transformer renames table/columns and strips prefixes from tag values
type Transformer struct {
	id               string
	outputTable      string
	columnMappings   map[string]string
	stripPrefixes    map[string]string
	cachedInput      *idrf.Bundle
	cachedOutput     *idrf.Bundle
	stripIndexes     map[int]string
}

// NewTransformer creates a column mapper transformer.
// outputTable overrides the target table name (empty = no override).
// columnMappings maps influx column names to target column names.
// stripPrefixes maps influx column names to prefixes that should be stripped from values.
func NewTransformer(id, outputTable string, columnMappings, stripPrefixes map[string]string) *Transformer {
	if columnMappings == nil {
		columnMappings = make(map[string]string)
	}
	if stripPrefixes == nil {
		stripPrefixes = make(map[string]string)
	}
	return &Transformer{
		id:             id,
		outputTable:    outputTable,
		columnMappings: columnMappings,
		stripPrefixes:  stripPrefixes,
	}
}

// ID returns the transformer's identifier
func (t *Transformer) ID() string {
	return t.id
}

// Prepare builds the mapped DataSet and output channel
func (t *Transformer) Prepare(input *idrf.Bundle) (*idrf.Bundle, error) {
	t.cachedInput = input
	dataSet := input.DataDef

	newColumns := make([]*idrf.Column, len(dataSet.Columns))
	t.stripIndexes = make(map[int]string)
	newTimeColumn := dataSet.TimeColumn

	for i, col := range dataSet.Columns {
		newName := col.Name
		newType := col.DataType

		if mapped, ok := t.columnMappings[col.Name]; ok {
			newName = mapped
		}

		// If the time column is being renamed, update the time column reference
		// and convert TIMESTAMPTZ to TIMESTAMP (without time zone) since the
		// target table likely uses a different time column type
		if col.Name == dataSet.TimeColumn && newName != col.Name {
			newTimeColumn = newName
			if newType == idrf.IDRFTimestamptz {
				newType = idrf.IDRFTimestamp
			}
		}

		newCol, err := idrf.NewColumn(newName, newType)
		if err != nil {
			return nil, fmt.Errorf("%s: could not create mapped column: %v", t.id, err)
		}
		newColumns[i] = newCol

		// Record which columns need prefix stripping
		if prefix, ok := t.stripPrefixes[col.Name]; ok {
			t.stripIndexes[i] = prefix
		}
	}

	tableName := dataSet.DataSetName
	if t.outputTable != "" {
		tableName = t.outputTable
	}

	newDataSet, err := idrf.NewDataSet(tableName, newColumns, newTimeColumn)
	if err != nil {
		return nil, fmt.Errorf("%s: could not create mapped data set: %v", t.id, err)
	}

	t.cachedOutput = &idrf.Bundle{
		DataDef:  newDataSet,
		DataChan: make(chan idrf.Row),
	}

	log.Printf("%s: Column mapping applied. Output table: %s, Time column: %s", t.id, tableName, newTimeColumn)
	return t.cachedOutput, nil
}

// Start consumes input rows, applies value transformations, and sends to output
func (t *Transformer) Start(errChan chan error) error {
	if t.cachedInput == nil || t.cachedOutput == nil {
		return fmt.Errorf("%s: Prepare must be called before Start", t.id)
	}

	defer close(t.cachedOutput.DataChan)
	log.Printf("%s: starting column mapping transformation", t.id)

	if err := utils.CheckError(errChan); err != nil {
		log.Printf("%s: error received from outside, aborting: %v", t.id, err)
		return nil
	}

	hasStripPrefixes := len(t.stripIndexes) > 0

	for row := range t.cachedInput.DataChan {
		if hasStripPrefixes {
			for idx, prefix := range t.stripIndexes {
				if row[idx] != nil {
					if s, ok := row[idx].(string); ok {
						row[idx] = strings.TrimPrefix(s, prefix)
					}
				}
			}
		}

		t.cachedOutput.DataChan <- row
	}

	return nil
}
