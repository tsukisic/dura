package daemon

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const cronMaxSearchYears = 8

// ParseScheduleExpr validates expr and returns the next firing time strictly
// after from in UTC. It unifies:
//   - Existing Dura syntax: "@every <duration>" (dur > 0), "@daily HH:MM"
//     (local time), and "@daily HH:MMZ" (UTC).
//   - Standard Cron shortcut macros (UTC): "@hourly", bare "@daily", "@weekly".
//   - Standard 5-field Cron expressions (UTC): "minute hour dom mon dow".
//
// Supported 5-field cron token syntax per comma-separated item:
//   - "*", "*/step", "a", "a-b", "a-b/step" (with step >= 1, a <= b).
//   - Ambiguous "a/step" without a range is explicitly rejected.
//   - For dow (day of week), both 0 and 7 map to Sunday.
//   - Vixie Cron dom+dow semantics: when both dom and dow are restricted
//     (neither is "*"), a day matches if either dom OR dow matches; when one
//     is "*", only the restricted field must match.
func ParseScheduleExpr(expr string, from time.Time) (time.Time, error) {
	s := strings.TrimSpace(expr)
	if s == "" {
		return time.Time{}, errors.New("schedule expression must not be empty")
	}

	switch {
	case strings.HasPrefix(s, "@every "):
		rawDur := strings.TrimSpace(strings.TrimPrefix(s, "@every "))
		dur, err := time.ParseDuration(rawDur)
		if err != nil || dur <= 0 {
			return time.Time{}, fmt.Errorf("invalid @every duration %q", rawDur)
		}
		return from.UTC().Add(dur), nil

	case s == "@every":
		return time.Time{}, errors.New("invalid @every schedule: duration is required")

	case strings.HasPrefix(s, "@daily "):
		return parseDailyHM(strings.TrimSpace(strings.TrimPrefix(s, "@daily ")), from)

	case s == "@daily":
		return nextCronTime("0 0 * * *", from)

	case s == "@hourly":
		return nextCronTime("0 * * * *", from)

	case s == "@weekly":
		return nextCronTime("0 0 * * 0", from)

	case strings.HasPrefix(s, "@"):
		return time.Time{}, fmt.Errorf("unsupported schedule macro %q", s)

	default:
		return nextCronTime(s, from)
	}
}

func parseDailyHM(rawHM string, from time.Time) (time.Time, error) {
	useUTC := strings.HasSuffix(rawHM, "Z")
	hm := strings.TrimSuffix(rawHM, "Z")
	parts := strings.Split(hm, ":")
	if len(parts) != 2 {
		return time.Time{}, fmt.Errorf("invalid @daily time %q (expected HH:MM)", rawHM)
	}
	hour, err1 := parseCronUint(parts[0])
	minute, err2 := parseCronUint(parts[1])
	if err1 != nil || err2 != nil || hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return time.Time{}, fmt.Errorf("invalid @daily time %q (expected 00:00..23:59)", rawHM)
	}
	loc := time.Local
	if useUTC {
		loc = time.UTC
	}
	base := from.In(loc)
	cand := time.Date(base.Year(), base.Month(), base.Day(), hour, minute, 0, 0, loc)
	if !cand.After(base) {
		cand = cand.AddDate(0, 0, 1)
	}
	return cand.UTC(), nil
}

type cronSchedule struct {
	minutes     uint64
	hours       uint64
	dom         uint64
	months      uint64
	dow         uint64
	domWildcard bool
	dowWildcard bool
}

func nextCronTime(expr string, from time.Time) (time.Time, error) {
	sched, err := parseCronExpr(expr)
	if err != nil {
		return time.Time{}, err
	}
	return sched.next(expr, from)
}

func parseCronExpr(expr string) (cronSchedule, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return cronSchedule{}, fmt.Errorf("invalid cron expression %q: expected 5 fields, got %d", expr, len(fields))
	}

	minutes, err := parseCronField("minute", fields[0], 0, 59, false)
	if err != nil {
		return cronSchedule{}, err
	}
	hours, err := parseCronField("hour", fields[1], 0, 23, false)
	if err != nil {
		return cronSchedule{}, err
	}
	dom, err := parseCronField("dom", fields[2], 1, 31, false)
	if err != nil {
		return cronSchedule{}, err
	}
	months, err := parseCronField("month", fields[3], 1, 12, false)
	if err != nil {
		return cronSchedule{}, err
	}
	dow, err := parseCronField("dow", fields[4], 0, 7, true)
	if err != nil {
		return cronSchedule{}, err
	}

	return cronSchedule{
		minutes:     minutes,
		hours:       hours,
		dom:         dom,
		months:      months,
		dow:         dow,
		domWildcard: fields[2] == "*",
		dowWildcard: fields[4] == "*",
	}, nil
}

func parseCronField(name, raw string, minVal, maxVal int, wrapSevenToZero bool) (uint64, error) {
	if raw == "" {
		return 0, fmt.Errorf("invalid cron %s field: empty", name)
	}
	var mask uint64
	for _, token := range strings.Split(raw, ",") {
		if token == "" {
			return 0, fmt.Errorf("invalid cron %s field %q: empty list item", name, raw)
		}
		tokMask, err := parseCronToken(name, token, minVal, maxVal, wrapSevenToZero)
		if err != nil {
			return 0, err
		}
		mask |= tokMask
	}
	if mask == 0 {
		return 0, fmt.Errorf("invalid cron %s field %q: matches no values", name, raw)
	}
	return mask, nil
}

func parseCronToken(name, token string, minVal, maxVal int, wrapSevenToZero bool) (uint64, error) {
	step := 1
	rangePart := token
	hasStep := false

	if strings.Contains(token, "/") {
		parts := strings.Split(token, "/")
		if len(parts) != 2 {
			return 0, fmt.Errorf("invalid cron %s token %q: multiple '/' separators", name, token)
		}
		rangePart = parts[0]
		parsedStep, err := parseCronUint(parts[1])
		if err != nil || parsedStep <= 0 {
			return 0, fmt.Errorf("invalid cron %s token %q: step must be a positive integer", name, token)
		}
		step = parsedStep
		hasStep = true
	}

	var lo, hi int
	switch {
	case rangePart == "*":
		lo, hi = minVal, maxVal
	case strings.Contains(rangePart, "-"):
		bounds := strings.Split(rangePart, "-")
		if len(bounds) != 2 {
			return 0, fmt.Errorf("invalid cron %s token %q: malformed range", name, token)
		}
		var err1, err2 error
		lo, err1 = parseCronUint(bounds[0])
		hi, err2 = parseCronUint(bounds[1])
		if err1 != nil || err2 != nil {
			return 0, fmt.Errorf("invalid cron %s token %q: non-integer range bound", name, token)
		}
		if lo < minVal || hi > maxVal {
			return 0, fmt.Errorf("invalid cron %s token %q: range %d-%d out of bounds [%d,%d]", name, token, lo, hi, minVal, maxVal)
		}
		if lo > hi {
			return 0, fmt.Errorf("invalid cron %s token %q: reversed range %d-%d", name, token, lo, hi)
		}
	default:
		if hasStep {
			return 0, fmt.Errorf("invalid cron %s token %q: ambiguous single-value step (use */step or a-b/step)", name, token)
		}
		val, err := parseCronUint(rangePart)
		if err != nil {
			return 0, fmt.Errorf("invalid cron %s token %q: invalid integer", name, token)
		}
		if val < minVal || val > maxVal {
			return 0, fmt.Errorf("invalid cron %s token %q: value %d out of bounds [%d,%d]", name, token, val, minVal, maxVal)
		}
		lo, hi = val, val
	}

	var mask uint64
	for v := lo; v <= hi; v += step {
		bit := v
		if wrapSevenToZero && bit == 7 {
			bit = 0
		}
		mask |= uint64(1) << uint(bit)
	}
	return mask, nil
}

func parseCronUint(s string) (int, error) {
	if s == "" {
		return 0, errors.New("empty integer")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("invalid digit in %q", s)
		}
	}
	return strconv.Atoi(s)
}

func (c cronSchedule) dayMatches(t time.Time) bool {
	domMatch := (c.dom & (uint64(1) << uint(t.Day()))) != 0
	dowMatch := (c.dow & (uint64(1) << uint(t.Weekday()))) != 0
	switch {
	case c.domWildcard && c.dowWildcard:
		return true
	case c.domWildcard:
		return dowMatch
	case c.dowWildcard:
		return domMatch
	default:
		// Standard Vixie Cron: when both dom and dow are restricted, either matches.
		return domMatch || dowMatch
	}
}

func (c cronSchedule) next(rawExpr string, from time.Time) (time.Time, error) {
	cand := from.UTC().Truncate(time.Minute).Add(time.Minute)
	limit := cand.AddDate(cronMaxSearchYears, 0, 0)

	for !cand.After(limit) {
		if (c.months & (uint64(1) << uint(cand.Month()))) == 0 {
			cand = time.Date(cand.Year(), cand.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !c.dayMatches(cand) {
			cand = time.Date(cand.Year(), cand.Month(), cand.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if (c.hours & (uint64(1) << uint(cand.Hour()))) == 0 {
			cand = cand.Truncate(time.Hour).Add(time.Hour)
			continue
		}
		if (c.minutes & (uint64(1) << uint(cand.Minute()))) == 0 {
			cand = cand.Add(time.Minute)
			continue
		}
		return cand, nil
	}
	return time.Time{}, fmt.Errorf("cron expression %q has no valid firing time within %d years", rawExpr, cronMaxSearchYears)
}
