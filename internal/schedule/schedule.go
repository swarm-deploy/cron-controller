// Package schedule parses and evaluates the controller's five-field cron expressions.
package schedule

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
	_ "time/tzdata" // Make IANA zones available in the scratch image.

	"github.com/robfig/cron/v3"
)

// InvalidScheduleError identifies an invalid cron expression or timezone.
type InvalidScheduleError struct {
	cause error
}

// ErrInvalidSchedule matches every invalid schedule.
var ErrInvalidSchedule = &InvalidScheduleError{}

func (e *InvalidScheduleError) Error() string { return "invalid_schedule" }

// Unwrap returns the underlying validation error.
func (e *InvalidScheduleError) Unwrap() error { return e.cause }

// Is matches the invalid schedule error category.
func (e *InvalidScheduleError) Is(target error) bool { return target == ErrInvalidSchedule }

var parser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// Schedule holds a validated cron expression and its effective timezone.
type Schedule struct {
	spec cron.Schedule
	zone string
}

// Location resolves the controller timezone, the environment, and UTC in that order.
func Location(controllerZone string) (*time.Location, error) {
	zone := controllerZone
	if zone == "" {
		zone = os.Getenv("TZ")
	}
	if zone == "" {
		zone = "UTC"
	}
	return loadLocation(zone)
}

func loadLocation(zone string) (*time.Location, error) {
	if zone == "" || zone == "Local" {
		return nil, errors.New("expected an IANA timezone")
	}
	return time.LoadLocation(zone)
}

// Parse validates a cron expression and its optional CRON_TZ prefix.
func Parse(expression, controllerZone string) (Schedule, error) {
	fields := strings.Fields(expression)
	location, fields, err := cronLocation(fields, controllerZone)
	if err != nil {
		return Schedule{}, &InvalidScheduleError{cause: err}
	}
	const cronFields = 5
	if len(fields) != cronFields {
		return Schedule{}, &InvalidScheduleError{cause: errors.New("expected five cron fields")}
	}
	spec, err := parser.Parse("CRON_TZ=" + location.String() + " " + strings.Join(fields, " "))
	if err != nil {
		return Schedule{}, &InvalidScheduleError{cause: fmt.Errorf("parse cron fields: %w", err)}
	}
	const leapYear = 2024
	probe := time.Date(leapYear, time.January, 1, 0, 0, 0, 0, location)
	if spec.Next(probe).IsZero() {
		return Schedule{}, &InvalidScheduleError{cause: errors.New("schedule has no matching calendar date")}
	}
	return Schedule{spec: spec, zone: location.String()}, nil
}

func cronLocation(fields []string, controllerZone string) (*time.Location, []string, error) {
	if len(fields) > 0 {
		if zone, ok := strings.CutPrefix(fields[0], "CRON_TZ="); ok {
			location, err := loadLocation(zone)
			return location, fields[1:], err
		}
	}
	location, err := Location(controllerZone)
	return location, fields, err
}

// Timezone returns the effective IANA timezone.
func (s Schedule) Timezone() string { return s.zone }

// Next returns the next occurrence strictly after after, in UTC, or zero if none exists.
func (s Schedule) Next(after time.Time) time.Time { return s.spec.Next(after).UTC() }

// NextN returns up to n future occurrences in UTC.
func (s Schedule) NextN(after time.Time, n int) []time.Time {
	var result []time.Time
	for next := s.Next(after); len(result) < n && !next.IsZero(); next = s.Next(next) {
		result = append(result, next)
	}
	return result
}

// Due describes the latest individual occurrences and the earlier gap.
type Due struct {
	// Individual contains the latest occurrences in chronological order.
	Individual []time.Time
	// GapFrom is the first earlier occurrence.
	GapFrom time.Time
	// GapTo is the last earlier occurrence.
	GapTo time.Time
	// GapCount counts earlier occurrences omitted from Individual.
	GapCount int
}

// EnumerateDue returns occurrences in (fromExclusiveUTC, toInclusiveUTC].
func (s Schedule) EnumerateDue(fromExclusiveUTC, toInclusiveUTC time.Time, maxIndividual int) Due {
	var result Due
	oldest := 0
	for next := s.Next(fromExclusiveUTC); !next.IsZero() && !next.After(toInclusiveUTC); next = s.Next(next) {
		if len(result.Individual) < maxIndividual {
			result.Individual = append(result.Individual, next)
			continue
		}
		if maxIndividual <= 0 {
			result.addGap(next)
			continue
		}
		result.addGap(result.Individual[oldest])
		result.Individual[oldest] = next
		oldest = (oldest + 1) % maxIndividual
	}
	if oldest > 0 {
		sorted := append([]time.Time(nil), result.Individual[oldest:]...)
		result.Individual = append(sorted, result.Individual[:oldest]...)
	}
	return result
}

func (d *Due) addGap(at time.Time) {
	if d.GapCount == 0 {
		d.GapFrom = at
	}
	d.GapTo = at
	d.GapCount++
}
