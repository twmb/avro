package avro

import (
	"fmt"
	"math"
	"reflect"
	"time"
	"unsafe"
)

// Every encoder and decoder converts a time through the functions here.

// timeLogical is a time logical type: a date or a timestamp, which is a
// time.Time, or a time of day, which is a time.Duration or a time.Time.
type timeLogical struct {
	kind string // the Avro type that it annotates
	name string // what an error calls a time that does not fit

	// A date or a timestamp has these two.
	fromTime func(time.Time) (int64, error)
	toTime   func(int64) time.Time

	// A time of day has these two.
	fromDuration func(time.Duration) (int64, error)
	toDuration   func(int64) (time.Duration, error)

	// layouts has the text that we take for a time. We write the first.
	layouts []string
}

var (
	timeLogicals = map[string]*timeLogical{
		"date":        {kind: "int", name: "date", fromTime: timeToDate, toTime: dateToTime, layouts: []string{time.DateOnly, time.RFC3339Nano}},
		"time-millis": {kind: "int", name: "time-millis", fromDuration: durationToTimeMillis, toDuration: timeMillisToDuration},
		"time-micros": {kind: "long", name: "time-micros", fromDuration: durationToTimeMicros, toDuration: timeMicrosToDuration},

		"timestamp-millis":       timestampOf(1e3, "milliseconds", false),
		"timestamp-micros":       timestampOf(1e6, "microseconds", false),
		"timestamp-nanos":        timestampOf(1e9, "nanoseconds", false),
		"local-timestamp-millis": timestampOf(1e3, "milliseconds", true),
		"local-timestamp-micros": timestampOf(1e6, "microseconds", true),
		"local-timestamp-nanos":  timestampOf(1e9, "nanoseconds", true),
	}
)

// goType returns the type that an any gets.
func (l *timeLogical) goType() reflect.Type {
	if l.toDuration != nil {
		return durationType
	}
	return timeType
}

// wire returns the wire integer of t, and time returns the time of a wire
// integer. A time of day is at epoch midnight, UTC.
func (l *timeLogical) wire(t time.Time) (int64, error) {
	if l.fromDuration != nil {
		return l.fromDuration(timeOfDay(t))
	}
	return l.fromTime(t)
}

func (l *timeLogical) time(n int64) (time.Time, error) {
	if l.toDuration != nil {
		d, err := l.toDuration(n)
		return timeOfDayToTime(d), err
	}
	return l.toTime(n), nil
}

func (l *timeLogical) ser(dst []byte, v reflect.Value, _ int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, l.kind)
	}
	n, err := l.integer(v)
	if err != nil {
		return nil, err
	}
	return appendVarlong(dst, n), nil
}

// integer returns the wire integer of v: a time.Time, a time.Duration, the text
// of a time, or a number, which is what an int or a long writes for it.
func (l *timeLogical) integer(v reflect.Value) (n int64, err error) {
	t := v.Type()
	switch {
	case t == timeType:
		n, err = l.wire(*(*time.Time)(addressOf(v)))
	case t == durationType && l.fromDuration != nil:
		n, err = l.fromDuration(time.Duration(v.Int()))
	case t.Kind() == reflect.String && t != jsonNumberType && l.layouts != nil:
		at, perr := l.parse(v.String())
		if perr != nil {
			return 0, semErr(v, l.kind)
		}
		n, err = l.wire(at)
	default:
		return avroInteger(v, l.kind)
	}
	if err != nil {
		return 0, semErrW(v, l.name, err)
	}
	return n, nil
}

func (l *timeLogical) parse(s string) (t time.Time, err error) {
	for _, layout := range l.layouts {
		if t, err = time.Parse(layout, s); err == nil {
			break
		}
	}
	return t, err
}

func (l *timeLogical) read(src []byte) (int64, []byte, error) {
	if l.kind == "int" {
		n, src, err := readVarint(src)
		return int64(n), src, err
	}
	return readVarlong(src)
}

func (l *timeLogical) deser(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	n, src, err := l.read(src)
	if err != nil {
		return nil, err
	}
	return src, l.set(indirectAlloc(v), n, sl)
}

// set stores the integer n in v: as a time, as text in a string, or as n.
func (l *timeLogical) set(v reflect.Value, n int64, sl *slab) error {
	t := v.Type()
	iface, text := v.Kind() == reflect.Interface, v.Kind() == reflect.String && t != jsonNumberType && l.layouts != nil
	switch {
	case l.toDuration != nil && (iface || t == durationType):
		d, err := l.toDuration(n)
		if err != nil {
			return err
		}
		if iface {
			return setIface(v, reflect.ValueOf(boxNum(sl, d)), l.kind)
		}
		v.SetInt(int64(d))
		return nil
	case !iface && !text && t != timeType:
		return setIntegerWire(v, n, l.kind, sl)
	}
	at, err := l.time(n)
	switch {
	case err != nil:
		return err
	case iface:
		return setIface(v, reflect.ValueOf(at), l.kind)
	case text:
		return setStringTarget(v, at.Format(l.layouts[0]), l.kind)
	}
	// v.Set(reflect.ValueOf(at)) would allocate a copy of at.
	*(*time.Time)(unsafe.Pointer(v.UnsafeAddr())) = at
	return nil
}

// codec returns the codec of a time.Time and of the time.Duration of a time of
// day.
func (l *timeLogical) codec(t reflect.Type) (c codec, ok bool) {
	switch {
	case t == timeType:
		return timeCodec(l, l.wire, l.time), true
	case t == durationType && l.toDuration != nil:
		return timeCodec(l, l.fromDuration, l.toDuration), true
	}
	return c, false
}

func timeCodec[T time.Time | time.Duration](l *timeLogical, wire func(T) (int64, error), from func(int64) (T, error)) codec {
	return codec{
		ser: func(dst []byte, p unsafe.Pointer, _ int) ([]byte, error) {
			n, err := wire(*(*T)(p))
			if err != nil {
				return nil, &SemanticError{GoType: reflect.TypeFor[T](), AvroType: l.name, Err: err}
			}
			return appendVarlong(dst, n), nil
		},
		deser: func(src []byte, p unsafe.Pointer, _ *slab) ([]byte, error) {
			n, src, err := l.read(src)
			if err != nil {
				return nil, err
			}
			t, err := from(n)
			if err != nil {
				return nil, err
			}
			*(*T)(p) = t
			return src, nil
		},
	}
}

// timestampOf returns the timestamp that counts units, of which a second has
// scale. A local one is a wall clock in no particular zone, and not an instant,
// as in Java and fastavro: we write t's clock as if it were UTC, and decode it
// in UTC, so it round trips.
//
// We write the spec's sec*1e9 + nsec for nanos. Java's
// TimestampNanosConversion.toLong subtracts 1_000_000 where it should subtract
// 1e9, so its nanos before 1970 are wrong by about 999ms.
func timestampOf(scale int64, units string, local bool) *timeLogical {
	nsec := 1e9 / scale // in a unit
	toTime := func(n int64) time.Time { return time.Unix(n/scale, n%scale*nsec).UTC() }
	return &timeLogical{kind: "long", name: "long", layouts: []string{time.RFC3339Nano}, toTime: toTime,
		fromTime: func(t time.Time) (int64, error) {
			if local {
				t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
			}
			// If n overflows, it wraps by 2^64, and its second is another.
			n := t.Unix()*scale + int64(t.Nanosecond())/nsec
			if toTime(n).Unix() != t.Unix() {
				return 0, fmt.Errorf("time %v overflows int64 %s since epoch", t, units)
			}
			return n, nil
		},
	}
}

func dateToTime(val int64) time.Time { return time.Unix(val*86400, 0).UTC() }

// timeToDate returns t's calendar date as days since 1970-01-01, whatever t's
// zone, as in Java and fastavro, or an error past an int32: a year past about
// +/-5.8 million.
func timeToDate(t time.Time) (int64, error) {
	y, m, d := t.Date()
	utc := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	days := utc.Unix() / 86400
	if days < math.MinInt32 || days > math.MaxInt32 {
		return 0, fmt.Errorf("date %v overflows int32 (days since epoch = %d)", t, days)
	}
	return days, nil
}

func timeMillisToDuration(val int64) (time.Duration, error) {
	return time.Duration(val) * time.Millisecond, nil
}

func durationToTimeMillis(d time.Duration) (int64, error) {
	ms := d.Milliseconds()
	if ms < math.MinInt32 || ms > math.MaxInt32 {
		return 0, fmt.Errorf("duration %v overflows int32", d)
	}
	return ms, nil
}

func durationToTimeMicros(d time.Duration) (int64, error) { return d.Microseconds(), nil }

// timeMicrosToDuration returns an error for a val that overflows a
// time.Duration.
func timeMicrosToDuration(val int64) (time.Duration, error) {
	if val > math.MaxInt64/int64(time.Microsecond) || val < math.MinInt64/int64(time.Microsecond) {
		return 0, fmt.Errorf("time-micros value %d overflows time.Duration", val)
	}
	return time.Duration(val) * time.Microsecond, nil
}

// timeOfDayToTime returns d on 1970-01-01 UTC, for a time-of-day in a
// time.Time. Encode ignores the date, so the time of day round trips.
func timeOfDayToTime(d time.Duration) time.Time {
	return time.Unix(0, int64(d)).UTC()
}

// timeOfDay returns the time of day on t's wall clock, whatever its date and
// zone.
func timeOfDay(t time.Time) time.Duration {
	return time.Duration(t.Hour())*time.Hour +
		time.Duration(t.Minute())*time.Minute +
		time.Duration(t.Second())*time.Second +
		time.Duration(t.Nanosecond())
}
