// Package rename provides a transformer that remaps the schema produced by the
// InfluxDB extractor onto the schema expected by the target TimescaleDB table.
//
// InfluxDB measurements and TimescaleDB tables frequently don't line up: the
// measurement may have a different name than the table (e.g. "trade" vs
// "trades"), and individual columns may be named differently (e.g. the influx
// "time" tag vs a "created_at" column, or a "symbol" tag vs "product_symbol").
//
// IDRF rows are positional ([]interface{} ordered by DataSet.Columns), so this
// transformer only rewrites the schema definition (column names, the data set /
// table name and the time column). The row data is forwarded unchanged.
package rename

import (
	"fmt"
	"log"

	"github.com/timescale/outflux/internal/idrf"
	"github.com/timescale/outflux/internal/utils"
)

// Transformer renames columns and/or the data set (table) name as data flows
// from the source (InfluxDB) schema to the target (TimescaleDB) schema.
type Transformer struct {
	id              string
	columnRenames   map[string]string
	outputTableName string
	bufferSize      uint16
	cachedInput     *idrf.Bundle
	cachedOutput    *idrf.Bundle
}

// NewTransformer creates a transformer that renames the given columns
// (source influx name -> target timescale name) and/or overrides the output
// table name. At least one of the two must be provided.
func NewTransformer(id string, columnRenames map[string]string, outputTableName string) (*Transformer, error) {
	if len(columnRenames) == 0 && outputTableName == "" {
		return nil, fmt.Errorf("rename transformer requires at least one column rename or an output table name")
	}

	renames := make(map[string]string, len(columnRenames))
	for src, dst := range columnRenames {
		if src == "" || dst == "" {
			return nil, fmt.Errorf("rename mapping can't have an empty source or destination ('%s':'%s')", src, dst)
		}
		renames[src] = dst
	}

	return &Transformer{
		id:              id,
		columnRenames:   renames,
		outputTableName: outputTableName,
	}, nil
}

// ID returns a string that identifies the transformer instance
func (t *Transformer) ID() string { return t.id }

// Prepare validates the renames against the incoming schema and produces the
// transformed data set definition together with the output data channel.
func (t *Transformer) Prepare(input *idrf.Bundle) (*idrf.Bundle, error) {
	origin := input.DataDef

	for src := range t.columnRenames {
		if origin.ColumnNamed(src) == nil {
			return nil, fmt.Errorf("%s: column '%s' selected for rename does not exist in the source measurement '%s'", t.id, src, origin.DataSetName)
		}
	}

	newColumns := make([]*idrf.Column, len(origin.Columns))
	seen := make(map[string]bool, len(origin.Columns))
	for i, col := range origin.Columns {
		newName := col.Name
		if renamed, ok := t.columnRenames[col.Name]; ok {
			newName = renamed
		}

		if seen[newName] {
			return nil, fmt.Errorf("%s: renaming produces a duplicate column name '%s'", t.id, newName)
		}
		seen[newName] = true

		newCol, err := idrf.NewColumn(newName, col.DataType)
		if err != nil {
			return nil, fmt.Errorf("%s: could not create renamed column '%s'\n%v", t.id, newName, err)
		}
		newColumns[i] = newCol
	}

	newTimeColumn := origin.TimeColumn
	if renamed, ok := t.columnRenames[origin.TimeColumn]; ok {
		newTimeColumn = renamed
	}

	newTableName := origin.DataSetName
	if t.outputTableName != "" {
		newTableName = t.outputTableName
	}

	newDataSet, err := idrf.NewDataSet(newTableName, newColumns, newTimeColumn)
	if err != nil {
		return nil, fmt.Errorf("%s: could not create the renamed data set definition\n%v", t.id, err)
	}

	log.Printf("%s: remapping schema '%s' -> '%s'", t.id, origin.String(), newDataSet.String())
	t.cachedInput = input
	t.cachedOutput = &idrf.Bundle{
		DataDef:  newDataSet,
		DataChan: make(chan idrf.Row, t.bufferSize),
	}

	return t.cachedOutput, nil
}

// Start forwards every row from the input channel to the output channel
// unchanged. Only the schema is remapped (in Prepare); the data is positional
// and therefore needs no transformation.
func (t *Transformer) Start(errChan chan error) error {
	if t.cachedInput == nil || t.cachedOutput == nil {
		return fmt.Errorf("%s: Prepare must be called before Start", t.id)
	}

	defer close(t.cachedOutput.DataChan)
	log.Printf("%s: starting schema rename transformation", t.id)
	if err := utils.CheckError(errChan); err != nil {
		log.Printf("%s: error received from outside, aborting: %v", t.id, err)
		return nil
	}

	input := t.cachedInput.DataChan
	output := t.cachedOutput.DataChan
	for row := range input {
		output <- row
	}

	return nil
}
