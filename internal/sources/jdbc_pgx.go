package sources

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The native Postgres read.
//
// scanRows goes through database/sql: every cell is decoded by pgx into a
// driver.Value (a heap box for each int64 and float64), copied through
// convertAssignRows into an interface holder, converted to a frame.Value and
// only then staged. At 50M rows of eight columns on 48 threads that was 54% of
// the CPU of postgres_ingest, with the eight readers each busy for the whole
// read. This path asks Postgres for binary results, takes the raw column bytes
// of each row and decodes the supported (declared kind, Postgres type) pairs
// straight into the staging columns, which is the same value convert would have
// produced for each pair: an integer is the integer, a float is the float's
// bits, a timestamp or date is its microseconds since the Unix epoch (an
// infinite one is null, as convert's parse of "infinity" leaves it), text is
// the text. A query with any other column, or a connection that answers in
// text, takes scanRows as before.

var (
	errShortRow = errors.New("a row came back with a different column count than its description")
	errBadWidth = errors.New("a binary column value has an unexpected width")
)

type pgCol uint8

const (
	pgInt8 pgCol = iota + 1
	pgInt4
	pgInt2
	pgFloat8
	pgFloat4
	pgInt8AsFloat
	pgInt4AsFloat
	pgInt2AsFloat
	pgBool
	pgTimestamp
	pgDate
	pgText
)

// pgColFor is the decoder for a declared kind reading a Postgres type, or 0.
func pgColFor(k frame.Kind, oid uint32) pgCol {
	switch k {
	case frame.KindInt:
		switch oid {
		case pgtype.Int8OID:
			return pgInt8
		case pgtype.Int4OID:
			return pgInt4
		case pgtype.Int2OID:
			return pgInt2
		}
	case frame.KindFloat:
		switch oid {
		case pgtype.Float8OID:
			return pgFloat8
		case pgtype.Float4OID:
			return pgFloat4
		case pgtype.Int8OID:
			return pgInt8AsFloat
		case pgtype.Int4OID:
			return pgInt4AsFloat
		case pgtype.Int2OID:
			return pgInt2AsFloat
		}
	case frame.KindBool:
		if oid == pgtype.BoolOID {
			return pgBool
		}
	case frame.KindTimestamp:
		if oid == pgtype.TimestampOID || oid == pgtype.TimestamptzOID {
			return pgTimestamp
		}
	case frame.KindDate:
		if oid == pgtype.DateOID {
			return pgDate
		}
	case frame.KindString:
		switch oid {
		case pgtype.TextOID, pgtype.VarcharOID, pgtype.BPCharOID, pgtype.NameOID:
			return pgText
		}
	}
	return 0
}

const (
	// microseconds from the Unix epoch to Postgres's, 2000-01-01.
	pgEpochMicros = 946684800 * 1_000_000
	microsPerDay  = 86400 * 1_000_000
)

// decode returns the staged cell for one non-null column value, and whether it
// is null after all (an infinite timestamp or date). ok is false for a value
// of an unexpected width, which the caller treats as a read failure.
func (c pgCol) decode(raw []byte) (p int64, null, ok bool) {
	switch c {
	case pgInt8:
		if len(raw) != 8 {
			return 0, false, false
		}
		return int64(binary.BigEndian.Uint64(raw)), false, true // #nosec G115 -- int8's binary send form is 8 big-endian two's-complement bytes; this reads them back as the signed value
	case pgInt4:
		if len(raw) != 4 {
			return 0, false, false
		}
		return int64(int32(binary.BigEndian.Uint32(raw))), false, true // #nosec G115 -- int4's binary send form is 4 big-endian two's-complement bytes; int32 reads them as the signed value
	case pgInt2:
		if len(raw) != 2 {
			return 0, false, false
		}
		return int64(int16(binary.BigEndian.Uint16(raw))), false, true // #nosec G115 -- int2's binary send form is 2 big-endian two's-complement bytes; int16 reads them as the signed value
	case pgFloat8:
		if len(raw) != 8 {
			return 0, false, false
		}
		return int64(binary.BigEndian.Uint64(raw)), false, true // #nosec G115 -- float8's 8 bytes are carried as raw bits in the int64 staging cell (the float column reads them back with Float64frombits), not converted as a number
	case pgFloat4:
		if len(raw) != 4 {
			return 0, false, false
		}
		return frame.PackFloat(float64(math.Float32frombits(binary.BigEndian.Uint32(raw)))), false, true
	case pgInt8AsFloat:
		if len(raw) != 8 {
			return 0, false, false
		}
		return frame.PackFloat(float64(int64(binary.BigEndian.Uint64(raw)))), false, true // #nosec G115 -- int8's binary send form is 8 big-endian two's-complement bytes; this reads the signed value before widening it to a float
	case pgInt4AsFloat:
		if len(raw) != 4 {
			return 0, false, false
		}
		return frame.PackFloat(float64(int32(binary.BigEndian.Uint32(raw)))), false, true // #nosec G115 -- int4's binary send form is 4 big-endian two's-complement bytes; int32 reads the signed value before widening it to a float
	case pgInt2AsFloat:
		if len(raw) != 2 {
			return 0, false, false
		}
		return frame.PackFloat(float64(int16(binary.BigEndian.Uint16(raw)))), false, true // #nosec G115 -- int2's binary send form is 2 big-endian two's-complement bytes; int16 reads the signed value before widening it to a float
	case pgBool:
		if len(raw) != 1 {
			return 0, false, false
		}
		if raw[0] != 0 {
			return 1, false, true
		}
		return 0, false, true
	case pgTimestamp:
		if len(raw) != 8 {
			return 0, false, false
		}
		v := int64(binary.BigEndian.Uint64(raw)) // #nosec G115 -- timestamp's binary send form is a signed int64 of microseconds since 2000-01-01, 8 big-endian two's-complement bytes
		if v == math.MaxInt64 || v == math.MinInt64 {
			return 0, true, true
		}
		return v + pgEpochMicros, false, true
	case pgDate:
		if len(raw) != 4 {
			return 0, false, false
		}
		d := int32(binary.BigEndian.Uint32(raw)) // #nosec G115 -- date's binary send form is a signed int32 of days since 2000-01-01, 4 big-endian two's-complement bytes
		if d == math.MaxInt32 || d == math.MinInt32 {
			return 0, true, true
		}
		return int64(d)*microsPerDay + pgEpochMicros, false, true
	}
	return 0, false, false
}

// scanPgx reads query over one pooled connection with binary results. It
// reports false, having emitted nothing, when the read is not one it takes;
// the caller then reads the query with scanRows.
func scanPgx(
	ctx context.Context, db *sql.DB, query string,
	fields []frame.Field, kinds []frame.Kind, batchRows int,
	emit func(*frame.Frame, error) bool,
) bool {
	conn, err := db.Conn(ctx)
	if err != nil {
		return false
	}
	defer conn.Close()
	handled := false
	_ = conn.Raw(func(dc any) error {
		sc, ok := dc.(*stdlib.Conn)
		if !ok {
			return nil
		}
		rows, err := sc.Conn().Query(ctx, query, pgx.QueryResultFormats{pgx.BinaryFormatCode})
		if err != nil {
			return nil
		}
		defer rows.Close()
		fds := rows.FieldDescriptions()
		if len(fds) != len(fields) {
			return nil
		}
		cols := make([]pgCol, len(fds))
		for i, fd := range fds {
			cols[i] = pgColFor(kinds[i], fd.DataTypeOID)
			if cols[i] == 0 || fd.Format != pgx.BinaryFormatCode {
				return nil
			}
		}
		handled = true
		st := newStaging(fields, kinds, batchRows)
		for rows.Next() {
			raw := rows.RawValues()
			if len(raw) != len(cols) {
				emit(nil, jdbcFailure("READ_FAILED", errShortRow))
				return nil
			}
			for i, c := range cols {
				r := raw[i]
				if r == nil {
					st.putNull(i)
					continue
				}
				if c == pgText {
					st.nulls[i] = append(st.nulls[i], false)
					st.text[i] = append(st.text[i], string(r))
					continue
				}
				p, null, ok := c.decode(r)
				if !ok {
					emit(nil, jdbcFailure("READ_FAILED", errBadWidth))
					return nil
				}
				st.nulls[i] = append(st.nulls[i], null)
				st.fixed[i] = append(st.fixed[i], p)
			}
			st.n++
			if st.n >= batchRows {
				if !emit(st.flush(), nil) {
					return nil
				}
			}
		}
		if err := rows.Err(); err != nil {
			emit(nil, jdbcFailure("READ_FAILED", err))
			return nil
		}
		if st.n > 0 {
			emit(st.flush(), nil)
		}
		return nil
	})
	return handled
}

// putNull stages a null in column c.
func (st *staging) putNull(c int) {
	st.nulls[c] = append(st.nulls[c], true)
	if st.kinds[c] == frame.KindString {
		st.text[c] = append(st.text[c], "")
	} else {
		st.fixed[c] = append(st.fixed[c], 0)
	}
}
