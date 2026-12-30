package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/jackc/pgx/v5"
)

// TransformArgs binds the stub's single `cfg` argument (same shape as Ingest).
type TransformArgs struct {
	Cfg BatchConfig `arg:"cfg"`
}

var validStatus = map[string]struct{}{
	"placed": {}, "paid": {}, "shipped": {},
	"delivered": {}, "returned": {}, "cancelled": {},
}

type aggCell struct {
	count int64
	cents int64
}

// lineAggregator is an io.Writer that parses complete COPY lines as they arrive
// from PgConn.CopyTo and updates the in-memory aggregate. Single-threaded:
// CopyTo calls Write synchronously; no full-buffer of source rows is kept.
type lineAggregator struct {
	carry   []byte
	agg     map[string]*aggCell
	rowsIn  int64
	dropped int64
	bytesIn int64
}

func (a *lineAggregator) Write(p []byte) (int, error) {
	a.bytesIn += int64(len(p))
	buf := p
	if len(a.carry) > 0 {
		buf = append(a.carry, p...)
		a.carry = nil
	}
	for {
		i := bytes.IndexByte(buf, '\n')
		if i < 0 {
			if len(buf) > 0 {
				a.carry = append(a.carry[:0], buf...)
			}
			return len(p), nil
		}
		line := string(buf[:i])
		buf = buf[i+1:]
		a.rowsIn++
		key, cents, ok := keepAndKey(line)
		if !ok {
			a.dropped++
			continue
		}
		cell := a.agg[key]
		if cell == nil {
			cell = &aggCell{}
			a.agg[key] = cell
		}
		cell.count++
		cell.cents += cents
	}
}

// Transform streams COPY source → parse/clean/aggregate (integer cents) → COPY mart.
// Source rows are not buffered. Phases: transform (stream+agg), write.
func Transform(actx airflow.Context, args TransformArgs) (map[string]any, error) {
	cfg := args.Cfg
	m := startMetrics()
	logger := actx.Logger()
	ctx := context.Context(actx)

	src, err := pgConnect(actx, cfg.ConnID)
	if err != nil {
		return nil, fmt.Errorf("connect (source): %w", err)
	}
	defer src.Close(ctx)
	dst, err := pgConnect(actx, cfg.ConnID)
	if err != nil {
		return nil, fmt.Errorf("connect (target): %w", err)
	}
	defer dst.Close(ctx)

	srcIdent := pgx.Identifier(strings.Split(cfg.SourceTable, ".")).Sanitize()
	dstIdent := pgx.Identifier(strings.Split(cfg.TargetTable, ".")).Sanitize()

	// --- stream + aggregate ----------------------------------------------
	t0 := time.Now()
	aggW := &lineAggregator{agg: make(map[string]*aggCell)}
	if _, err := src.PgConn().CopyTo(ctx, aggW, "COPY "+srcIdent+" TO STDOUT"); err != nil {
		return nil, fmt.Errorf("copy out: %w", err)
	}
	if len(aggW.carry) > 0 {
		return nil, fmt.Errorf("truncated row at end of stream")
	}
	rowsKept := aggW.rowsIn - aggW.dropped
	transformS := time.Since(t0).Seconds()

	// --- write -----------------------------------------------------------
	t1 := time.Now()
	tx, err := dst.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if _, err := tx.Exec(ctx, "TRUNCATE "+dstIdent); err != nil {
		return nil, fmt.Errorf("truncate: %w", err)
	}
	keys := make([]string, 0, len(aggW.agg))
	for k := range aggW.agg {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out bytes.Buffer
	for _, key := range keys {
		cell := aggW.agg[key]
		fmt.Fprintf(&out, "%s\t%s\t%d\t%s\n", cfg.BatchID, key, cell.count, centsToRevenue(cell.cents))
	}
	if _, err := tx.Conn().PgConn().CopyFrom(ctx, &out, "COPY "+dstIdent+" FROM STDIN"); err != nil {
		return nil, fmt.Errorf("copy in: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	writeS := time.Since(t1).Seconds()

	result := m.finish(rowsKept, aggW.bytesIn)
	result["batch_id"] = cfg.BatchID
	result["language"] = "go"
	result["source_table"] = cfg.SourceTable
	result["target_table"] = cfg.TargetTable
	result["row_count"] = rowsKept
	result["rows_in"] = aggW.rowsIn
	result["rows_dropped"] = aggW.dropped
	result["rows_kept"] = rowsKept
	result["mart_rows"] = int64(len(aggW.agg))
	result["read_elapsed_s"] = nil
	result["transform_elapsed_s"] = round3(transformS)
	result["write_elapsed_s"] = round3(writeS)
	result["stream_mode"] = "copy_writer_stream"
	if transformS > 0 && aggW.rowsIn > 0 {
		result["transform_rows_per_s"] = int64(float64(aggW.rowsIn) / transformS)
	}
	logger.InfoContext(actx, "transform finished",
		"rows_in", aggW.rowsIn, "dropped", aggW.dropped, "mart_rows", len(aggW.agg),
		"transform_s", result["transform_elapsed_s"])
	return result, nil
}

// Ensure lineAggregator implements io.Writer.
var _ io.Writer = (*lineAggregator)(nil)

func keepAndKey(line string) (string, int64, bool) {
	fields := strings.Split(line, "\t")
	if len(fields) != fieldsPerRow {
		return "", 0, false
	}
	orderID, customerID, orderTS, status, amount, currency, country := fields[0], fields[1], fields[2], fields[3], fields[4], fields[5], fields[6]
	if oid, err := strconv.ParseInt(orderID, 10, 64); err != nil || oid <= 0 {
		return "", 0, false
	}
	if cid, err := strconv.ParseInt(customerID, 10, 64); err != nil || cid <= 0 {
		return "", 0, false
	}
	if !isYMDPrefix(orderTS) {
		return "", 0, false
	}
	if _, ok := validStatus[status]; !ok {
		return "", 0, false
	}
	cents, ok := parseCents(amount)
	if !ok || cents <= 0 {
		return "", 0, false
	}
	cur := strings.ToUpper(strings.TrimSpace(currency))
	if len(cur) != 3 || !isAlpha(cur) {
		return "", 0, false
	}
	if country == "" || country == `\N` {
		return "", 0, false
	}
	key := orderTS[:10] + "\t" + country + "\t" + status + "\t" + cur
	return key, cents, true
}

func isYMDPrefix(s string) bool {
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return false
	}
	for _, i := range []int{0, 1, 2, 3, 5, 6, 8, 9} {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isAlpha(s string) bool {
	for _, r := range s {
		if !unicode.IsLetter(r) {
			return false
		}
	}
	return true
}

func parseCents(amount string) (int64, bool) {
	if amount == "" || amount == `\N` {
		return 0, false
	}
	neg := amount[0] == '-'
	body := amount
	if neg {
		body = amount[1:]
	}
	dot := strings.IndexByte(body, '.')
	if dot < 0 || len(body)-dot-1 != 2 {
		return 0, false
	}
	whole, frac := body[:dot], body[dot+1:]
	w, err1 := strconv.ParseInt(whole, 10, 64)
	f, err2 := strconv.ParseInt(frac, 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	v := w*100 + f
	if neg {
		return -v, true
	}
	return v, true
}

func centsToRevenue(cents int64) string {
	sign := ""
	if cents < 0 {
		sign = "-"
		cents = -cents
	}
	return fmt.Sprintf("%s%d.%02d", sign, cents/100, cents%100)
}
