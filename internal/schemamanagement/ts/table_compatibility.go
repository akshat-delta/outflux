package ts

import (
	"fmt"
	"log"

	"github.com/timescale/outflux/internal/idrf"
)

func isExistingTableCompatible(existingColumns []*columnDesc, requiredColumns []*idrf.Column, timeCol string) error {
	columnsByName := make(map[string]*columnDesc)
	for _, column := range existingColumns {
		columnsByName[column.columnName] = column
	}

	for _, reqColumn := range requiredColumns {
		colName := reqColumn.Name
		var existingCol *columnDesc
		var ok bool
		if existingCol, ok = columnsByName[colName]; !ok {
			return fmt.Errorf("Required column %s not found in existing table", colName)
		}

		existingType := pgTypeToIdrf(existingCol.dataType)
		// Some PostgreSQL/TimescaleDB column types can't be modelled in IDRF
		// (enums, domains and other user-defined types are reported as
		// 'USER-DEFINED' by information_schema and map to IDRFUnknown). For these
		// we can't statically reason about compatibility, so we defer validation
		// to PostgreSQL itself at COPY time. This lets, for example, an InfluxDB
		// string tag be ingested into a TimescaleDB enum column.
		if existingType == idrf.IDRFUnknown {
			log.Printf("WARN: existing column '%s' has type '%s' which Outflux can't model (e.g. an enum or custom type). "+
				"Skipping the type-compatibility check; TimescaleDB will validate the incoming values during ingestion.",
				colName, existingCol.dataType)
		} else if !existingType.CanFitInto(reqColumn.DataType) {
			return fmt.Errorf(
				"Required column %s of type %s is not compatible with existing type %s",
				colName, reqColumn.DataType, existingType)
		}

		// Only time column is allowed to have a NOT NULL constraint
		if !existingCol.isColumnNullable() && existingCol.columnName != timeCol {
			return fmt.Errorf("Existing column %s is not nullable. Can't guarantee data transfer", existingCol.columnName)
		}
	}

	return nil
}
