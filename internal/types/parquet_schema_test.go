package types

import (
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestFlatParquetSchemas(t *testing.T) {
	tests := []struct {
		name           string
		schema         *parquet.Schema
		optionalFields []string
		requiredFields []string
	}{
		{
			name:           "free bike",
			schema:         parquet.SchemaOf(new(FlatBike)),
			optionalFields: []string{"lat", "lon", "rental_uri_android", "rental_uri_ios", "rental_uri_web", "vehicle_type_id", "last_reported", "current_range_meters", "current_fuel_percent", "station_id", "home_station_id", "pricing_plan_id", "vehicle_equipment", "available_until"},
			requiredFields: []string{"timestamp", "last_updated", "ttl", "version", "bike_id", "is_reserved", "is_disabled"},
		},
		{
			name:           "vehicle",
			schema:         parquet.SchemaOf(new(FlatVehicle)),
			optionalFields: []string{"lat", "lon", "rental_uri_android", "rental_uri_ios", "rental_uri_web", "vehicle_type_id", "last_reported", "current_range_meters", "current_fuel_percent", "station_id", "home_station_id", "pricing_plan_id", "vehicle_equipment", "available_until"},
			requiredFields: []string{"timestamp", "last_updated", "ttl", "version", "vehicle_id", "is_reserved", "is_disabled"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, field := range test.optionalFields {
				assertColumnOptionality(t, test.schema, field, true)
			}
			for _, field := range test.requiredFields {
				assertColumnOptionality(t, test.schema, field, false)
			}
		})
	}
}

func assertColumnOptionality(t *testing.T, schema *parquet.Schema, field string, wantOptional bool) {
	t.Helper()
	column, ok := schema.Lookup(field)
	if !ok {
		t.Fatalf("schema has no %q column", field)
	}
	if gotOptional := column.Node.Optional(); gotOptional != wantOptional {
		t.Errorf("column %q optional = %t, want %t", field, gotOptional, wantOptional)
	}
}
