package types

import (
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
	Lat *common.Latitude `parquet:"lat,omitempty"`
	// The longitude of the vehicle.
	Lon *common.Longitude `parquet:"lon,omitempty"`
	// Is the vehicle currently reserved?
	IsReserved bool `parquet:"is_reserved"`
	// Is the vehicle currently disabled (broken)?
	IsDisabled bool `parquet:"is_disabled"`
	// Contains rental uris for Android, iOS, and web in the android, ios, and web fields (added in v1.1).
	RentalUriAndroid *string `parquet:"rental_uri_android,omitempty"`
	RentalUriIOS     *string `parquet:"rental_uri_ios,omitempty"`
	RentalUriWeb     *string `parquet:"rental_uri_web,omitempty"`
	// The vehicle_type_id of this vehicle (added in v2.1-RC).
	VehicleTypeID *common.ID `parquet:"vehicle_type_id,omitempty"`
	// The last time this vehicle reported its status to the operator's backend (added in v2.1-RC).
	LastReported time.Time `parquet:"last_reported,omitempty"`
	// The furthest distance in meters that the vehicle can travel without recharging or refueling with the vehicle's current charge or fuel (added in v2.1-RC).
	CurrentRangeMeters *float64 `parquet:"current_range_meters,omitempty"`
	// This value represents the current percentage, expressed from 0 to 1, of fuel or battery power remaining in the vehicle. Added in v2.3-RC.
	CurrentFuelPercent *float64 `parquet:"current_fuel_percent,omitempty"`
	// Identifier referencing the station_id if the vehicle is currently at a station (added in v2.1-RC2).
	StationID *common.ID `parquet:"station_id,omitempty"`
	// The station_id of the station this vehicle must be returned to (added in v2.3-RC).
	HomeStationID *common.ID `parquet:"home_station_id,omitempty"`
	// The plan_id of the pricing plan this vehicle is eligible for (added in v2.2).
	PricingPlanID *common.ID `parquet:"pricing_plan_id,omitempty"`
	// List of vehicle equipment provided by the operator in addition to the accessories already provided in the vehicle. Added in v2.3.
	VehicleEquipment string `parquet:"vehicle_equipment,omitempty"`
	// The date and time when any rental of the vehicle must be completed. Added in v2.3.
	AvailableUntil *common.DateTime `parquet:"available_until,omitempty"`
}

func FlattenVehicleStatus(status *vehicle_status.VehicleStatus, timestamp int64) FlatVehicleStatus {
	if status == nil {
		return FlatVehicleStatus{}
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
		var vehicleEquipment string
		if vehicle.VehicleEquipment != nil {
			// iterate over vehicle equipment and join them with a comma
			equipmentList := make([]string, 0, len(vehicle.VehicleEquipment))
			for _, equipment := range vehicle.VehicleEquipment {
				equipmentList = append(equipmentList, string(equipment))
			}
			vehicleEquipment = strings.Join(equipmentList, ", ")
		}

		// cast string of LastReported to time.Time
		var lastReported time.Time
		if vehicle.LastReported != nil {
			lastReported, _ = time.Parse("2006-01-02T15:04:05-07:00", string(*vehicle.LastReported))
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
	}
}
