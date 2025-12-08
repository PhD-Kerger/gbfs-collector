package types

import (
	"strings"

	"github.com/phd-kerger/gbfs-go-adapter/common"
	free_bike_status "github.com/phd-kerger/gbfs-go-adapter/models/v2.3/free_bike_status"
)

type FlatFreeBikeStatus struct {
	Data []FlatBike
}

type FlatBike struct {
	// Timestamp when the data was scraped
	Timestamp int64 `parquet:"timestamp"`
	// Last time the data in the feed was updated in POSIX time (epoch seconds).
	LastUpdated common.PosixTimestamp `parquet:"last_updated"`
	// Number of seconds before the data in the feed will be updated again (0 if the data should always be refreshed).
	TTL uint64 `parquet:"ttl"`
	// GBFS version number to which the feed conforms, according to the versioning framework
	// (added in v1.1).
	Version common.Version `parquet:"version"`
	// Rotating (as of v2.0) identifier of a vehicle.
	BikeID common.ID `parquet:"bike_id"`
	// The latitude of the vehicle.
	Lat *common.Latitude `parquet:"lat,omitempty"`
	// The longitude of the vehicle.
	Lon *common.Longitude `parquet:"lon,omitempty"`
	// Is the vehicle currently reserved?
	IsReserved bool `parquet:"is_reserved"`
	// Is the vehicle currently disabled (broken)?
	IsDisabled bool `parquet:"is_disabled"`
	// Contains rental uris for Android, iOS, and web in the android, ios, and web fields (added in v1.1).
	RentalUriAndroid *common.URI `parquet:"rental_uri_android,omitempty"`
	RentalUriIOS     *common.URI `parquet:"rental_uri_ios,omitempty"`
	RentalUriWeb     *common.URI `parquet:"rental_uri_web,omitempty"`
	// The vehicle_type_id of this vehicle (added in v2.1-RC).
	VehicleTypeID *common.ID `parquet:"vehicle_type_id,omitempty"`
	// The last time this vehicle reported its status to the operator's backend in POSIX time (added in v2.1-RC).
	LastReported *common.PosixTimestamp `parquet:"last_reported,omitempty"`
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

func FlattenFreeBikeStatus(status *free_bike_status.FreeBikeStatus, timestamp int64) FlatFreeBikeStatus {
	if status == nil {
		return FlatFreeBikeStatus{}
	}
	bikes := make([]FlatBike, 0, len(status.Data.Bikes))
	for _, bike := range status.Data.Bikes {
		// Initialize rental URI variables
		var rentalUriAndroid, rentalUriIOS, rentalUriWeb *common.URI
		if bike.RentalUris != nil {
			rentalUriAndroid = bike.RentalUris.Android
			rentalUriIOS = bike.RentalUris.Ios
			rentalUriWeb = bike.RentalUris.Web
		}

		// Initialize vehicle equipment
		var vehicleEquipment string
		if bike.VehicleEquipment != nil {
			// iterate over vehicle equipment and join them with a comma
			equipmentList := make([]string, 0, len(bike.VehicleEquipment))
			for _, equipment := range bike.VehicleEquipment {
				equipmentList = append(equipmentList, string(equipment))
			}
			vehicleEquipment = strings.Join(equipmentList, ", ")
		}

		bikes = append(bikes, FlatBike{
			Timestamp:          timestamp,
			LastUpdated:        status.LastUpdated,
			TTL:                status.TTL,
			Version:            status.Version,
			BikeID:             bike.BikeID,
			Lat:                bike.Lat,
			Lon:                bike.Lon,
			IsReserved:         bike.IsReserved,
			IsDisabled:         bike.IsDisabled,
			RentalUriAndroid:   rentalUriAndroid,
			RentalUriIOS:       rentalUriIOS,
			RentalUriWeb:       rentalUriWeb,
			VehicleTypeID:      bike.VehicleTypeID,
			LastReported:       bike.LastReported,
			CurrentRangeMeters: bike.CurrentRangeMeters,
			CurrentFuelPercent: bike.CurrentFuelPercent,
			StationID:          bike.StationID,
			HomeStationID:      bike.HomeStationID,
			PricingPlanID:      bike.PricingPlanID,
			VehicleEquipment:   vehicleEquipment,
			AvailableUntil:     bike.AvailableUntil,
		})
	}
	return FlatFreeBikeStatus{
		Data: bikes,
	}
}
