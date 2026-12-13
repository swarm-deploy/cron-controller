package schedule

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func instant(t *testing.T, stamp string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, stamp)
	require.NoError(t, err)
	return at
}

func TestDST(t *testing.T) {
	cases := []struct {
		name, cron, from string
		want             []string
	}{
		{
			"spring forward skips the unscheduled local minute", "CRON_TZ=America/New_York 30 2 * * *",
			"2026-03-07T00:00:00Z", []string{"2026-03-07T07:30:00Z", "2026-03-09T06:30:00Z"},
		},
		{
			"fall back fires in both repeated hours", "CRON_TZ=America/New_York 30 1 * * *",
			"2026-11-01T04:00:00Z", []string{"2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := Parse(tc.cron, "UTC")
			require.NoError(t, err)
			var want []time.Time
			for _, stamp := range tc.want {
				want = append(want, instant(t, stamp))
			}
			assert.Equal(t, want, parsed.NextN(instant(t, tc.from), len(want)))
		})
	}
}

func TestCronValidationAndTimezone(t *testing.T) {
	for _, tc := range []struct{ expr, zone, env, want string }{
		{" \tCRON_TZ=Asia/Tokyo \t0 0 * * * \n", "Europe/Moscow", "America/New_York", "Asia/Tokyo"},
		{"0 0 * * *", "Europe/Moscow", "America/New_York", "Europe/Moscow"},
		{"0 0 * * *", "", "America/New_York", "America/New_York"},
		{"0 0 * * *", "", "", "UTC"},
		{"* * * * * *", "", "", ""},
		{"@daily", "", "", ""},
		{"@hourly", "", "", ""},
		{"", "", "", ""},
		{"CRON_TZ= * * * * *", "", "", ""},
		{"CRON_TZ=America/Invalid * * * * *", "", "", ""},
		{"CRON_TZ=UTC", "", "", ""},
		{"TZ=UTC * * * * *", "", "", ""},
		{"CRON_TZ =UTC * * * * *", "", "", ""},
		{"60 * * * *", "", "", ""},
		{"* * * * *", "Invalid/Zone", "", ""},
		{"* * * * *", "", "Invalid/Zone", ""},
	} {
		t.Run(tc.expr+"/"+tc.zone+"/"+tc.env, func(t *testing.T) {
			t.Setenv("TZ", tc.env)
			parsed, err := Parse(tc.expr, tc.zone)
			if tc.want == "" {
				require.ErrorIs(t, err, ErrInvalidSchedule)
				var typed *InvalidScheduleError
				assert.ErrorAs(t, err, &typed)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, parsed.Timezone())
		})
	}
}

func TestDowntimeGap(t *testing.T) {
	from := instant(t, "2026-12-01T00:00:00Z")
	to := from.AddDate(0, 0, 7)
	for _, tc := range []struct {
		name, cron              string
		max, individuals, count int
		interval                time.Duration
	}{
		{"minute schedule", "* * * * *", 60, 60, 10020, time.Minute},
		{"daily schedule", "0 0 * * *", 60, 7, 0, 24 * time.Hour},
		{"gap only", "0 0 * * *", 0, 0, 7, 24 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := Parse(tc.cron, "UTC")
			require.NoError(t, err)
			due := parsed.EnumerateDue(from, to, tc.max)
			assert.Equal(t, tc.count, due.GapCount)
			require.Len(t, due.Individual, tc.individuals)
			if tc.count > 0 {
				assert.Equal(t, from.Add(tc.interval), due.GapFrom)
				assert.Equal(t, from.Add(time.Duration(tc.count)*tc.interval), due.GapTo)
			} else {
				assert.True(t, due.GapFrom.IsZero())
				assert.True(t, due.GapTo.IsZero())
			}
			for i, occurrence := range due.Individual {
				assert.Equal(t, from.Add(time.Duration(tc.count+i+1)*tc.interval), occurrence)
			}
		})
	}
}

func TestImpossibleAndLeapDaySchedules(t *testing.T) {
	for _, expr := range []string{"0 0 31 2 *", "0 0 30 2 *", "0 0 31 4 *"} {
		_, err := Parse(expr, "UTC")
		require.ErrorIs(t, err, ErrInvalidSchedule, expr)
	}
	leap, err := Parse("0 0 29 2 *", "UTC")
	require.NoError(t, err)
	assert.Equal(t, instant(t, "2028-02-29T00:00:00Z"), leap.Next(instant(t, "2026-01-01T00:00:00Z")))
}
