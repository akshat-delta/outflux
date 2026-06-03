package rename

import (
	"fmt"
	"testing"

	"github.com/timescale/outflux/internal/idrf"
)

func TestNewTransformer(t *testing.T) {
	testCases := []struct {
		desc        string
		renames     map[string]string
		outputTable string
		expectErr   bool
	}{
		{desc: "no renames and no output table is an error", expectErr: true},
		{desc: "empty source not allowed", renames: map[string]string{"": "dst"}, expectErr: true},
		{desc: "empty destination not allowed", renames: map[string]string{"src": ""}, expectErr: true},
		{desc: "only output table is fine", outputTable: "trades"},
		{desc: "only renames is fine", renames: map[string]string{"time": "created_at"}},
		{desc: "both is fine", renames: map[string]string{"time": "created_at"}, outputTable: "trades"},
	}

	for _, tc := range testCases {
		trans, err := NewTransformer("id", tc.renames, tc.outputTable)
		if tc.expectErr && err == nil {
			t.Errorf("test: %s\nexpected error, none received", tc.desc)
		} else if !tc.expectErr && err != nil {
			t.Errorf("test: %s\nunexpected error: %v", tc.desc, err)
		}

		if tc.expectErr || err != nil {
			continue
		}

		if trans.id != "id" || trans.outputTableName != tc.outputTable {
			t.Errorf("test: %s\ntransformer not properly initialized", tc.desc)
		}
	}
}

func TestID(t *testing.T) {
	trans := &Transformer{id: "some-id"}
	if trans.ID() != "some-id" {
		t.Error("unexpected id value")
	}
}

func TestPrepare(t *testing.T) {
	cols := []*idrf.Column{
		{Name: "time", DataType: idrf.IDRFTimestamptz},
		{Name: "side", DataType: idrf.IDRFString},
		{Name: "symbol", DataType: idrf.IDRFString},
		{Name: "price", DataType: idrf.IDRFDouble},
	}
	originDs, _ := idrf.NewDataSet("trade", cols, "time")

	t.Run("renames columns, time column and table name", func(t *testing.T) {
		trans, _ := NewTransformer("id", map[string]string{"time": "created_at", "symbol": "product_symbol"}, "trades")
		out, err := trans.Prepare(&idrf.Bundle{DataDef: originDs})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		def := out.DataDef
		if def.DataSetName != "trades" {
			t.Errorf("expected table name 'trades', got '%s'", def.DataSetName)
		}
		if def.TimeColumn != "created_at" {
			t.Errorf("expected time column 'created_at', got '%s'", def.TimeColumn)
		}

		expected := []string{"created_at", "side", "product_symbol", "price"}
		if len(def.Columns) != len(expected) {
			t.Fatalf("expected %d columns, got %d", len(expected), len(def.Columns))
		}
		for i, name := range expected {
			if def.Columns[i].Name != name {
				t.Errorf("column %d: expected '%s', got '%s'", i, name, def.Columns[i].Name)
			}
			if def.Columns[i].DataType != cols[i].DataType {
				t.Errorf("column %d: data type changed from %s to %s", i, cols[i].DataType, def.Columns[i].DataType)
			}
		}

		if out.DataChan == nil {
			t.Error("output data channel not created")
		}
		if trans.cachedInput == nil || trans.cachedOutput == nil {
			t.Error("bundles not cached")
		}
	})

	t.Run("output table only keeps column names", func(t *testing.T) {
		trans, _ := NewTransformer("id", nil, "trades")
		out, err := trans.Prepare(&idrf.Bundle{DataDef: originDs})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if out.DataDef.DataSetName != "trades" || out.DataDef.TimeColumn != "time" {
			t.Errorf("unexpected remap: %s", out.DataDef.String())
		}
		if out.DataDef.Columns[0].Name != "time" {
			t.Error("columns should be unchanged when only the table is overridden")
		}
	})

	t.Run("renaming a missing column is an error", func(t *testing.T) {
		trans, _ := NewTransformer("id", map[string]string{"missing": "x"}, "")
		if _, err := trans.Prepare(&idrf.Bundle{DataDef: originDs}); err == nil {
			t.Error("expected error renaming a non-existent column")
		}
	})

	t.Run("renaming that collides with an existing column is an error", func(t *testing.T) {
		trans, _ := NewTransformer("id", map[string]string{"symbol": "side"}, "")
		if _, err := trans.Prepare(&idrf.Bundle{DataDef: originDs}); err == nil {
			t.Error("expected error when a rename produces a duplicate column name")
		}
	})
}

func TestStart(t *testing.T) {
	t.Run("fails when Prepare not called", func(t *testing.T) {
		trans := &Transformer{id: "id"}
		if trans.Start(nil) == nil {
			t.Error("expected error when Prepare was not called")
		}
	})

	t.Run("exits early on external error without forwarding", func(t *testing.T) {
		errChan := make(chan error, 1)
		errChan <- fmt.Errorf("external error")
		out := make(chan idrf.Row)
		trans := &Transformer{
			cachedInput:  &idrf.Bundle{},
			cachedOutput: &idrf.Bundle{DataChan: out},
		}
		if err := trans.Start(errChan); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if _, ok := <-out; ok {
			t.Error("output channel should be closed with no rows")
		}
	})

	t.Run("forwards rows unchanged", func(t *testing.T) {
		in := make(chan idrf.Row, 2)
		out := make(chan idrf.Row, 2)
		errChan := make(chan error)
		in <- []interface{}{"2020-01-01", "buy", "BTC", 1.5}
		in <- []interface{}{"2020-01-02", "sell", "ETH", 2.5}
		close(in)
		trans := &Transformer{
			cachedInput:  &idrf.Bundle{DataChan: in},
			cachedOutput: &idrf.Bundle{DataChan: out},
		}
		if err := trans.Start(errChan); err != nil {
			t.Errorf("unexpected error: %v", err)
		}

		got := [][]interface{}{}
		for row := range out {
			got = append(got, row)
		}
		if len(got) != 2 {
			t.Fatalf("expected 2 rows forwarded, got %d", len(got))
		}
		if got[0][1] != "buy" || got[1][2] != "ETH" {
			t.Errorf("rows were altered: %v", got)
		}
	})
}
