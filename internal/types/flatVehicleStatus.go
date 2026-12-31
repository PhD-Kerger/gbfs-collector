package types

import (
	"fmt"
	"strings"
	"time"

	"github.com/phd-kerger/gbfs-go-adapter/common"
	vehicle_status "github.com/phd-kerger/gbfs-go-adapter/models/v3.0/vehicle_status"
)

type FlatVehicleStatus struct {
	Data []FlatVehicle
}

type FlatVehicle struct {
	// Timestamp when the data was scraped
	Timestamp int64 `parquet:"timestamp"`
	// Last time the data in the feed was updated in POSIX time (epoch seconds).
	LastUpdated time.Time `parquet:"last_updated"`
	// Number of seconds before the data in the feed will be updated again (0 if the data should always be refreshed).
	TTL uint64 `parquet:"ttl"`
	// GBFS version number to which the feed conforms, according to the versioning framework
	Version common.Version `parquet:"version"`
	// Rotating (as of v2.0) identifier of a vehicle.
	VehicleID common.ID `parquet:"vehicle_id"`
	// The latitude of the vehicle.
	Lat *common.Latitude `parquet:"lat"`
	// The longitude of the vehicle.
	Lon *common.Longitude `parquet:"lon"`
	// Is the vehicle currently reserved?
	IsReserved bool `parquet:"is_reserved"`
	// Is the vehicle currently disabled (broken)?
	IsDisabled bool `parquet:"is_disabled"`
	// Contains rental uris for Android, iOS, and web in the android, ios, and web fields (added in v1.1).
	RentalUriAndroid *string `parquet:"rental_uri_android"`
	RentalUriIOS     *string `parquet:"rental_uri_ios"`
	RentalUriWeb     *string `parquet:"rental_uri_web"`
	// The vehicle_type_id of this vehicle (added in v2.1-RC).
	VehicleTypeID *common.ID `parquet:"vehicle_type_id"`
	// The last time this vehicle reported its status to the operator's backend (added in v2.1-RC).
	LastReported *time.Time `parquet:"last_reported"`
	// The furthest distance in meters that the vehicle can travel without recharging or refueling with the vehicle's current charge or fuel (added in v2.1-RC).
	CurrentRangeMeters *float64 `parquet:"current_range_meters"`
	// This value represents the current percentage, expressed from 0 to 1, of fuel or battery power remaining in the vehicle. Added in v2.3-RC.
	CurrentFuelPercent *float64 `parquet:"current_fuel_percent"`
	// Identifier referencing the station_id if the vehicle is currently at a station (added in v2.1-RC2).
	StationID *common.ID `parquet:"station_id"`
	// The station_id of the station this vehicle must be returned to (added in v2.3-RC).
	HomeStationID *common.ID `parquet:"home_station_id"`
	// The plan_id of the pricing plan this vehicle is eligible for (added in v2.2).
	PricingPlanID *common.ID `parquet:"pricing_plan_id"`
	// List of vehicle equipment provided by the operator in addition to the accessories already provided in the vehicle. Added in v2.3.
	VehicleEquipment *string `parquet:"vehicle_equipment"`
	// The date and time when any rental of the vehicle must be completed. Added in v2.3.
	AvailableUntil *common.DateTime `parquet:"available_until"`
}

func FlattenVehicleStatus(status *vehicle_status.VehicleStatus, timestamp int64) (FlatVehicleStatus, error) {
	if status == nil {
		return FlatVehicleStatus{}, nil
	}
	vehicles := make([]FlatVehicle, 0, len(status.Data.Vehicles))
	for _, vehicle := range status.Data.Vehicles {
		// Initialize rental URI variables
		var rentalUriAndroid, rentalUriIOS, rentalUriWeb *string
		if vehicle.RentalUris != nil {
			if vehicle.RentalUris.Android != nil {
				android := string(*vehicle.RentalUris.Android)
				rentalUriAndroid = &android
			}
			if vehicle.RentalUris.Ios != nil {
				ios := string(*vehicle.RentalUris.Ios)
				rentalUriIOS = &ios
			}
			if vehicle.RentalUris.Web != nil {
				web := string(*vehicle.RentalUris.Web)
				rentalUriWeb = &web
			}
		}

		// Initialize vehicle equipment
		var vehicleEquipment *string
		if vehicle.VehicleEquipment != nil {
			equipmentList := make([]string, 0, len(vehicle.VehicleEquipment))
			for _, equipment := range vehicle.VehicleEquipment {
				equipmentList = append(equipmentList, string(equipment))
			}
			joinedEquipment := strings.Join(equipmentList, ", ")
			vehicleEquipment = &joinedEquipment
		}

		var lastReported *time.Time
		if vehicle.LastReported != nil {
			parsedLastReported, err := time.Parse(time.RFC3339Nano, string(*vehicle.LastReported))
			if err != nil {
				return FlatVehicleStatus{}, fmt.Errorf("parse last_reported for vehicle %q: %w", vehicle.VehicleID, err)
			}
			lastReported = &parsedLastReported
		}

		vehicles = append(vehicles, FlatVehicle{
			Timestamp:          timestamp,
			LastUpdated:        status.LastUpdated,
			TTL:                (status.TTL),
			Version:            status.Version,
			VehicleID:          (vehicle.VehicleID),
			Lat:                (vehicle.Lat),
			Lon:                (vehicle.Lon),
			IsReserved:         vehicle.IsReserved,
			IsDisabled:         vehicle.IsDisabled,
			RentalUriAndroid:   rentalUriAndroid,
			RentalUriIOS:       rentalUriIOS,
			RentalUriWeb:       rentalUriWeb,
			VehicleTypeID:      vehicle.VehicleTypeID,
			LastReported:       lastReported,
			CurrentRangeMeters: vehicle.CurrentRangeMeters,
			CurrentFuelPercent: vehicle.CurrentFuelPercent,
			StationID:          (vehicle.StationID),
			HomeStationID:      (vehicle.HomeStationID),
			PricingPlanID:      (vehicle.PricingPlanID),
			VehicleEquipment:   vehicleEquipment,
			AvailableUntil:     vehicle.AvailableUntil,
		})
	}
	return FlatVehicleStatus{
		Data: vehicles,
	}, nil
}
