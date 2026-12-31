package daemon

import (
	"testing"
	"time"
)

func TestParseScheduleExpr_Valid(t *testing.T) {
	t.Parallel()

	utc := func(y int, m time.Month, d, hh, mm, ss int) time.Time {
		return time.Date(y, m, d, hh, mm, ss, 0, time.UTC)
	}

	cases := []struct {
		name string
		expr string
		from time.Time
		want time.Time
	}{
		{
			name: "every_duration",
			expr: "@every 5m",
			from: utc(2026, time.January, 10, 12, 0, 30),
			want: utc(2026, time.January, 10, 12, 5, 30),
		},
		{
			name: "daily_hm_utc_same_day",
			expr: "@daily 14:30Z",
			from: utc(2026, time.January, 10, 12, 0, 0),
			want: utc(2026, time.January, 10, 14, 30, 0),
		},
		{
			name: "daily_hm_utc_exact_advances_next_day",
			expr: "@daily 14:30Z",
			from: utc(2026, time.January, 10, 14, 30, 0),
			want: utc(2026, time.January, 11, 14, 30, 0),
		},
		{
			name: "bare_daily_macro",
			expr: "@daily",
			from: utc(2026, time.January, 10, 0, 0, 0),
			want: utc(2026, time.January, 11, 0, 0, 0),
		},
		{
			name: "hourly_macro",
			expr: "@hourly",
			from: utc(2026, time.January, 10, 12, 0, 0),
			want: utc(2026, time.January, 10, 13, 0, 0),
		},
		{
			name: "weekly_macro",
			expr: "@weekly",
			// 2026-01-10 is Saturday; next Sunday 00:00Z is 2026-01-11.
			from: utc(2026, time.January, 10, 18, 15, 0),
			want: utc(2026, time.January, 11, 0, 0, 0),
		},
		{
			name: "every_15_minutes",
			expr: "*/15 * * * *",
			from: utc(2026, time.January, 10, 12, 15, 0),
			want: utc(2026, time.January, 10, 12, 30, 0),
		},
		{
			name: "every_15_minutes_with_seconds",
			expr: "*/15 * * * *",
			from: utc(2026, time.January, 10, 12, 14, 59),
			want: utc(2026, time.January, 10, 12, 15, 0),
		},
		{
			name: "weekday_business_hours_step",
			expr: "0 9-17/2 * * 1-5",
			// 2026-01-09 is Friday 17:00Z -> next is Monday 2026-01-12 09:00Z.
			from: utc(2026, time.January, 9, 17, 0, 0),
			want: utc(2026, time.January, 12, 9, 0, 0),
		},
		{
			name: "sunday_0_and_7",
			expr: "30 23 * * 0,7",
			// 2026-01-11 is Sunday.
			from: utc(2026, time.January, 10, 23, 30, 0),
			want: utc(2026, time.January, 11, 23, 30, 0),
		},
		{
			name: "sunday_7_only",
			expr: "30 23 * * 7",
			from: utc(2026, time.January, 11, 23, 30, 0),
			want: utc(2026, time.January, 18, 23, 30, 0),
		},
		{
			name: "dow_range_ending_at_7",
			expr: "0 8 * * 6-7",
			// 2026-01-09 is Friday -> next Saturday 2026-01-10 08:00Z.
			from: utc(2026, time.January, 9, 8, 0, 0),
			want: utc(2026, time.January, 10, 8, 0, 0),
		},
		{
			name: "leap_day_feb_29_within_4_years",
			expr: "0 0 29 2 *",
			from: utc(2024, time.March, 1, 0, 0, 0),
			want: utc(2028, time.February, 29, 0, 0, 0),
		},
		{
			name: "leap_day_feb_29_across_non_leap_century",
			expr: "0 0 29 2 *",
			// 2100 is NOT a leap year; next Feb 29 after 2096 is 2104.
			from: utc(2096, time.March, 1, 0, 0, 0),
			want: utc(2104, time.February, 29, 0, 0, 0),
		},
		{
			name: "dom_and_dow_union_matches_dow_first",
			expr: "0 12 15 * 1",
			// 2026-01-10 is Saturday; Monday is Jan 12, dom 15 is Thu Jan 15.
			// Union semantics -> Jan 12 matches first.
			from: utc(2026, time.January, 10, 0, 0, 0),
			want: utc(2026, time.January, 12, 12, 0, 0),
		},
		{
			name: "dom_and_dow_union_matches_dom_first",
			expr: "0 12 15 * 1",
			// From Tue 2026-01-13 -> Thu Jan 15 matches before Mon Jan 19.
			from: utc(2026, time.January, 13, 0, 0, 0),
			want: utc(2026, time.January, 15, 12, 0, 0),
		},
		{
			name: "dom_only_restricted",
			expr: "0 12 15 * *",
			from: utc(2026, time.January, 10, 0, 0, 0),
			want: utc(2026, time.January, 15, 12, 0, 0),
		},
		{
			name: "dow_only_restricted",
			expr: "0 12 * * 1",
			from: utc(2026, time.January, 10, 0, 0, 0),
			want: utc(2026, time.January, 12, 12, 0, 0),
		},
		{
			name: "year_rollover",
			expr: "0 0 1 1 *",
			from: utc(2026, time.December, 31, 23, 59, 0),
			want: utc(2027, time.January, 1, 0, 0, 0),
		},
		{
			name: "comma_list_and_ranges",
			expr: "5,10-12,55 23 * * *",
			from: utc(2026, time.January, 10, 23, 10, 0),
			want: utc(2026, time.January, 10, 23, 11, 0),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseScheduleExpr(tc.expr, tc.from)
			if err != nil {
				t.Fatalf("ParseScheduleExpr(%q, %v) unexpected error: %v", tc.expr, tc.from, err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("ParseScheduleExpr(%q, %v) = %v, want %v", tc.expr, tc.from, got, tc.want)
			}
			if got.Location() != time.UTC {
				t.Fatalf("ParseScheduleExpr(%q) returned non-UTC location %v", tc.expr, got.Location())
			}
		})
	}
}

func TestParseScheduleExpr_DailyLocalTimeCompatibility(t *testing.T) {
	t.Parallel()

	// Verify @daily HH:MM (local time) matches legacy ParseSchedule exactly.
	from := time.Date(2026, time.June, 15, 10, 0, 0, 0, time.UTC)
	for _, expr := range []string{"@daily 09:30", "@daily 23:45", "@daily 09:30Z", "@every 30s"} {
		want, err := ParseSchedule(expr, from)
		if err != nil {
			t.Fatalf("legacy ParseSchedule(%q): %v", expr, err)
		}
		got, err := ParseScheduleExpr(expr, from)
		if err != nil {
			t.Fatalf("ParseScheduleExpr(%q): %v", expr, err)
		}
		if !got.Equal(want) {
			t.Fatalf("ParseScheduleExpr(%q) = %v, legacy ParseSchedule = %v", expr, got, want)
		}
	}
}

func TestParseScheduleExpr_Invalid(t *testing.T) {
	t.Parallel()

	from := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	badExprs := []struct {
		name string
		expr string
	}{
		{"empty", ""},
		{"whitespace_only", "   "},
		{"impossible_feb_31", "0 0 31 2 *"},
		{"impossible_feb_30", "0 0 30 2 *"},
		{"impossible_apr_31", "0 0 31 4 *"},
		{"zero_step", "*/0 * * * *"},
		{"negative_step", "*/-5 * * * *"},
		{"ambiguous_single_value_step", "5/15 * * * *"},
		{"minute_out_of_range", "60 * * * *"},
		{"hour_out_of_range", "* 24 * * *"},
		{"dom_zero", "* * 0 * *"},
		{"dom_32", "* * 32 * *"},
		{"month_zero", "* * * 0 *"},
		{"month_13", "* * * 13 *"},
		{"dow_8", "* * * * 8"},
		{"reversed_range", "5-2 * * * *"},
		{"four_fields", "* * * *"},
		{"six_fields", "* * * * * *"},
		{"trailing_comma", "1,2, * * * *"},
		{"leading_comma", ",1,2 * * * *"},
		{"double_comma", "1,,2 * * * *"},
		{"double_slash", "*/2/3 * * * *"},
		{"signed_value", "+1 * * * *"},
		{"non_numeric", "abc * * * *"},
		{"every_zero", "@every 0s"},
		{"every_negative", "@every -5m"},
		{"every_empty", "@every"},
		{"daily_bad_time", "@daily 25:00"},
		{"daily_bad_minute", "@daily 12:60Z"},
		{"unknown_macro", "@monthly"},
	}

	for _, tc := range badExprs {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseScheduleExpr(tc.expr, from)
			if err == nil {
				t.Fatalf("ParseScheduleExpr(%q) unexpectedly succeeded with %v", tc.expr, got)
			}
		})
	}
}
