// SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
// SPDX-License-Identifier: MIT

package match

import (
	"cmp"
	"fmt"
	"iter"
	"slices"
	"strconv"

	"github.com/MKuranowski/PolishTrainsGTFS/polish_trains_gtfs/realtime/fact"
	"github.com/MKuranowski/PolishTrainsGTFS/polish_trains_gtfs/realtime/schedules"
	"github.com/MKuranowski/PolishTrainsGTFS/polish_trains_gtfs/realtime/source"
	"github.com/MKuranowski/PolishTrainsGTFS/polish_trains_gtfs/realtime/util/time2"
)

func TripUpdates(real *source.Operations, static *schedules.Package, stats *Stats) *fact.Container {
	c := &fact.Container{
		Schema:      "https://mkuran.pl/gtfs/polish_trains/live.schema.json",
		Timestamp:   real.Timestamp.In(time2.PolishTimezone),
		TripUpdates: make([]*fact.TripUpdate, 0, len(real.Trains)),
	}
	for _, t := range real.Trains {
		updates := TripUpdate(t, static, stats)
		for _, u := range updates {
			if !u.IsEmpty() {
				c.TripUpdates = append(c.TripUpdates, u)
			}
		}
	}
	return c
}

func TripUpdate(real *source.OperationTrain, static *schedules.Package, stats *Stats) []*fact.TripUpdate {
	trip := Trip(real.TrainID, static)
	if stats != nil {
		if trip != nil {
			stats.Matched++
		} else if !static.Dates.Contains(real.OperatingDate) {
			stats.OutsideFeedDates++
		} else {
			stats.Unmatched++
		}
	}

	if trip == nil {
		return nil
	}
	tripIDs := trip.GetTripIDs()

	if isEntireTripCancelled(real) {
		updates := make([]*fact.TripUpdate, len(tripIDs))
		for i, tripID := range tripIDs {
			updates[i] = newTripUpdate(trip, tripID)
			updates[i].Cancelled = true
		}
		return updates
	}

	slices.SortFunc(real.Stops, func(a, b *source.OperationTrainStop) int { return cmp.Compare(a.ActualSequence, b.ActualSequence) })

	if isOnDetour(real, trip, static.Stops) {
		updates := make([]*fact.TripUpdate, len(tripIDs))
		for i, tripID := range tripIDs {
			updates[i] = newTripUpdate(trip, tripID)

			if i == 0 {
				updates[i].Detour = true
				updates[i].StopTimes = getDetourStopTimeUpdates(real.Stops, static)
			} else {
				updates[i].Cancelled = true
			}
		}

		return updates
	}

	// Build lookup tables for updates
	realStopByPLKSequence := make(map[int]*source.OperationTrainStop, len(real.Stops))
	for _, stop := range real.Stops {
		realStopByPLKSequence[stop.PlannedSequence] = stop
	}
	updateIndexByTripID := make(map[string]int, len(tripIDs))
	updates := make([]*fact.TripUpdate, len(tripIDs))
	for i, tripID := range tripIDs {
		updateIndexByTripID[tripID] = i
		updates[i] = newTripUpdate(trip, tripID)
	}

	// Generate stop-time updates
	for _, st := range trip.StopTimes {
		i, ok := updateIndexByTripID[st.GTFSTripID]
		if !ok {
			panic("schedules.Trip.GetTripIDs did not return all trip ids")
		}

		realUpdate := realStopByPLKSequence[st.PLKSequence]
		if realUpdate == nil {
			continue
		}

		update := &fact.StopTimeUpdate{Sequence: st.GTFSSequence}
		if realUpdate.Cancelled {
			update.Cancelled = true
		} else {
			update.Confirmed = realUpdate.Confirmed
			stopTimezone := static.StopTimezones[st.StopID]
			update.Arrival = realUpdate.LiveArrival.AsLocalTimeIn(stopTimezone)
			update.Departure = realUpdate.LiveDeparture.AsLocalTimeIn(stopTimezone)
			update.Platform = st.Platform
			update.Track = st.Track
		}
		updates[i].StopTimes = append(updates[i].StopTimes, update)
	}

	return updates
}

func isEntireTripCancelled(real *source.OperationTrain) bool {
	if len(real.Stops) == 0 {
		return real.Status == "X"
	}
	for _, s := range real.Stops {
		if !s.Cancelled {
			return false
		}
	}
	return true
}

func isOnDetour(real *source.OperationTrain, trip *schedules.Trip, canonicalStops map[string]string) bool {
	// Train is on detour if one of its real stops is not on the trip.
	// We permit opposite (scheduled stop not in real), as that indicates lack of realtime data.
	scheduledStops := trip.GetStopIDs()

	/// HOTFIX: Bohumin - Zebrzydowice trains will sometimes report their first real stop
	// as Petrovice u Karvine, even if they don't stop there. Don't consider that a detour.
	if scheduledStops.Has("179223") && scheduledStops.Has("75507") {
		scheduledStops.Add("179221")
	}

	for stopID := range getAllRealStopIDs(real.Stops, canonicalStops) {
		if !scheduledStops.Has(stopID) {
			return true
		}
	}
	return false
}

func getAllRealStopIDs(stops []*source.OperationTrainStop, canonicalStops map[string]string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, stop := range stops {
			stopID := canonicalStops[strconv.Itoa(stop.StopID)]
			if stopID == "" {
				continue
			}
			if !yield(stopID) {
				return
			}
		}
	}
}

func getDetourStopTimeUpdates(stops []*source.OperationTrainStop, static *schedules.Package) []*fact.StopTimeUpdate {
	updates := make([]*fact.StopTimeUpdate, 0, len(stops))
	idx := 1000

	for _, stop := range stops {
		stopID := static.Stops[strconv.Itoa(stop.StopID)]
		if stopID != "" && !stop.Cancelled {
			stopTimezone := static.StopTimezones[stopID]
			updates = append(updates, &fact.StopTimeUpdate{
				Sequence:  idx,
				StopID:    stopID + "_FALLBACK",
				Arrival:   stop.LiveArrival.AsLocalTimeIn(stopTimezone),
				Departure: stop.LiveDeparture.AsLocalTimeIn(stopTimezone),
				Confirmed: stop.Confirmed,
			})
			idx++
		}
	}

	return updates
}

func newTripUpdate(t *schedules.Trip, tripID string) *fact.TripUpdate {
	return &fact.TripUpdate{
		ID:           fmt.Sprintf("U_%s_%s", t.GTFSStartDate, tripID),
		TripSelector: fact.TripSelector{TripID: tripID, GTFSStartDate: t.GTFSStartDate},
		AgencyID:     t.AgencyID,
		Numbers:      t.Numbers,
	}
}
