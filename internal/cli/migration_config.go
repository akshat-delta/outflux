package cli

import (
	ingestionConf "github.com/timescale/outflux/internal/ingestion/config"
	"github.com/timescale/outflux/internal/schemamanagement/schemaconfig"
)

// MigrationConfig contains the configurable parameters for migrating an InfluxDB to TimescaleDB
type MigrationConfig struct {
	RetentionPolicy                      string
	OutputSchema                         string
	OutputSchemaStrategy                 schemaconfig.SchemaStrategy
	From                                 string
	To                                   string
	Limit                                uint64
	ChunkSize                            uint16
	BatchSize                            uint16
	Quiet                                bool
	DataBuffer                           uint16
	MaxParallel                          uint8
	RollbackAllMeasureExtractionsOnError bool
	CommitStrategy                       ingestionConf.CommitStrategy
	SchemaOnly                           bool
	TagsAsJSON                           bool
	TagsCol                              string
	FieldsAsJSON                         bool
	FieldsCol                            string
	OnConflictConvertIntToFloat          bool
	ChunkTimeInterval                    string
	// ColumnRenames maps an InfluxDB column name (tag, field or 'time') to the
	// column name in the target TimescaleDB table (e.g. "symbol" -> "product_symbol").
	ColumnRenames map[string]string
	// OutputTableName overrides the name of the target TimescaleDB table. When
	// empty the InfluxDB measurement name is used. Only valid when migrating a
	// single measurement.
	OutputTableName string
}
