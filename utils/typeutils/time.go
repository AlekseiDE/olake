package typeutils

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/datazip-inc/olake/constants"
)

type Time struct {
	time.Time
}

// UnmarshalJSON overrides the default unmarshalling for CustomTime
func (ct *Time) UnmarshalJSON(b []byte) error {
	// Remove the quotes around the date string
	str := strings.Trim(string(b), "\"")
	time, err := parseStringTimestamp(str, true)
	if err != nil {
		return err
	}

	*ct = Time{time}
	return nil
}

// Before reports whether the time instant ct is before u
func (ct Time) Before(u Time) bool {
	return ct.Time.Before(u.Time)
}

// After reports whether the time instant ct is after u
func (ct Time) After(u Time) bool {
	return ct.Time.After(u.Time)
}

// Equal reports whether ct and u represent the same time instant
func (ct Time) Equal(u Time) bool {
	return ct.Time.Equal(u.Time)
}

// Compare compares the time instant ct with u. If ct is before u, it returns -1;
// if ct is after u, it returns +1; if they're the same, it returns 0.
func (ct Time) Compare(u Time) int {
	if ct.Before(u) {
		return -1
	}
	if ct.After(u) {
		return 1
	}
	return 0
}

// Date is a calendar day with no time of day or zone, such as a MySQL DATE. It holds midnight UTC
// of the day, and is written to a date column.
//
// Date and DateTime print as the time.Time they embed, which is what _olake_id hashes: a String
// method on either would change the ids of existing rows.
type Date struct {
	time.Time
}

// DateTime is a date and wall-clock time with no zone, such as a MySQL DATETIME. It holds the wall
// clock read as UTC, and is written to a timestamp (without zone) column. It is not the BSON
// primitive.DateTime.
type DateTime struct {
	time.Time
}

// NewDate keeps the calendar day t shows, dropping its time of day and zone.
func NewDate(t time.Time) Date {
	year, month, day := t.Date()
	return Date{time.Date(year, month, day, 0, 0, 0, 0, time.UTC)}
}

// NewDateTime keeps the wall clock t shows, dropping its zone.
func NewDateTime(t time.Time) DateTime {
	year, month, day := t.Date()
	hour, minute, second := t.Clock()
	return DateTime{time.Date(year, month, day, hour, minute, second, t.Nanosecond(), time.UTC)}
}

// EpochDays is the number of days from 1970-01-01, as an iceberg or parquet date column stores it.
// The division is exact: a Date is midnight UTC.
func (d Date) EpochDays() int32 {
	return int32(d.Unix() / 86400) // #nosec G115 -- days of years 1..9999 fit int32
}

// MarshalJSON writes the day alone, with no time or zone.
func (d Date) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.Format(constants.StateDateFormat))
}

// MarshalJSON writes the wall clock with no zone.
func (t DateTime) MarshalJSON() ([]byte, error) {
	return json.Marshal(t.Format(constants.StateDateTimeFormat))
}
