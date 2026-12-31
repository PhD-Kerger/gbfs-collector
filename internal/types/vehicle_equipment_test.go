package types

import (
	"testing"
	"time"

	"github.com/phd-kerger/gbfs-go-adapter/common"
	free_bike_status "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/free_bike_status"
	vehicle_status "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/vehicle_status"
)

func TestFlattenVehicleStatusPreservesOptionalLastReported(t *testing.T) {
	status := &vehicle_status.VehicleStatus{
		Data: vehicle_status.Data{
			Vehicles: []vehicle_status.Vehicle{{}},
		},
	}
	flattened, err := FlattenVehicleStatus(status, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := flattened.Data[0].LastReported; got != nil {
		t.Fatalf("missing source last_reported became %v, want nil", got)
	}

	reported := common.Timestamp("2026-12-31T09:00:00.123Z")
	status.Data.Vehicles[0].LastReported = &reported
	flattened, err = FlattenVehicleStatus(status, 1)
	if err != nil {
		t.Fatal(err)
	}
	want, err := time.Parse(time.RFC3339Nano, string(reported))
	if err != nil {
		t.Fatal(err)
	}
	if got := flattened.Data[0].LastReported; got == nil || !got.Equal(want) {
		t.Fatalf("last_reported = %v, want %v", got, want)
	}

	invalid := common.Timestamp("not-a-timestamp")
	status.Data.Vehicles[0].LastReported = &invalid
	if _, err := FlattenVehicleStatus(status, 1); err == nil {
		t.Fatal("invalid last_reported was accepted")
	}
}

func TestFlattenVehicleEquipmentPreservesOptionalPresence(t *testing.T) {
	tests := []struct {
		name string
		got  func([]common.VehicleEquipment) (*string, error)
	}{
		{
			name: "GBFS v2",
			got: func(equipment []common.VehicleEquipment) (*string, error) {
				status := &free_bike_status.FreeBikeStatus{
					Data: free_bike_status.Data{
						Bikes: []free_bike_status.Bike{{VehicleEquipment: equipment}},
					},
				}
				return FlattenFreeBikeStatus(status, 1).Data[0].VehicleEquipment, nil
			},
		},
		{
			name: "GBFS v3",
			got: func(equipment []common.VehicleEquipment) (*string, error) {
				status := &vehicle_status.VehicleStatus{
					Data: vehicle_status.Data{
						Vehicles: []vehicle_status.Vehicle{{VehicleEquipment: equipment}},
					},
				}
				flattened, err := FlattenVehicleStatus(status, 1)
				if err != nil {
					return nil, err
				}
				return flattened.Data[0].VehicleEquipment, nil
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := test.got(nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != nil {
				t.Fatalf("nil source equipment became %q, want nil", *got)
			}

			empty, err := test.got([]common.VehicleEquipment{})
			if err != nil {
				t.Fatal(err)
			}
			if empty == nil || *empty != "" {
				t.Fatalf("empty source equipment = %v, want pointer to empty string", empty)
			}

			got, err = test.got([]common.VehicleEquipment{common.ChildSeatA, common.WinterTires})
			if err != nil {
				t.Fatal(err)
			}
			if got == nil || *got != "child_seat_a, winter_tires" {
				t.Fatalf("source equipment = %v, want pointer to joined values", got)
			}
		})
	}
}
