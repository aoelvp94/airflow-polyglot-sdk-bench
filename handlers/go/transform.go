package main

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/airflow"
	"github.com/jackc/pgx/v5"
)

// TransformArgs binds the stub's single `cfg` argument (same shape as Ingest).
type TransformArgs struct {
	Cfg BatchConfig `arg:"cfg"`
}

var (
	currencyRe   = regexp.MustCompile(`^[A-Z]{3}$`)
	amountRe     = regexp.MustCompile(`^-?\d+\.\d{2}$`)
	datePrefixRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}`)
	validStatus  = map[string]struct{}{
		"placed": {}, "paid": {}, "shipped": {},
		"delivered": {}, "returned": {}, "cancelled": {},
	}
)

type aggCell struct {
	count int64
	cents int64
}

// Transform reads COPY text into memory, aggregates with integer cents, writes the mart.
// Phases are timed separately (read / transform / write). Single-threaded; stdlib+pgx only.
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

	// --- read ------------------------------------------------------------
	t0 := time.Now()
	var buf bytes.Buffer
	if _, err := src.PgConn().CopyTo(ctx, &buf, "COPY "+srcIdent+" TO STDOUT"); err != nil {
		return nil, fmt.Errorf("copy out: %w", err)
	}
	raw := buf.Bytes()
	bytesIn := int64(len(raw))
	readS := time.Since(t0).Seconds()

	// --- transform -------------------------------------------------------
	t1 := time.Now()
	agg := make(map[string]*aggCell)
	var rowsIn, rowsDropped int64
	for len(raw) > 0 {
		i := bytes.IndexByte(raw, '\n')
		if i < 0 {
			return nil, fmt.Errorf("truncated row at end of stream")
		}
		line := string(raw[:i])
		raw = raw[i+1:]
		rowsIn++
		key, cents, ok := keepAndKey(line)
		if !ok {
			rowsDropped++
			continue
		}
		cell := agg[key]
		if cell == nil {
			cell = &aggCell{}
			agg[key] = cell
		}
		cell.count++
		cell.cents += cents
	}
	rowsKept := rowsIn - rowsDropped
	transformS := time.Since(t1).Seconds()

	// --- write -----------------------------------------------------------
	t2 := time.Now()
	tx, err := dst.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if _, err := tx.Exec(ctx, "TRUNCATE "+dstIdent); err != nil {
		return nil, fmt.Errorf("truncate: %w", err)
	}
	keys := make([]string, 0, len(agg))
	for k := range agg {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out bytes.Buffer
	for _, key := range keys {
		cell := agg[key]
		fmt.Fprintf(&out, "%s\t%s\t%d\t%s\n", cfg.BatchID, key, cell.count, centsToRevenue(cell.cents))
	}
	if _, err := tx.Conn().PgConn().CopyFrom(ctx, &out, "COPY "+dstIdent+" FROM STDIN"); err != nil {
		return nil, fmt.Errorf("copy in: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	writeS := time.Since(t2).Seconds()

	result := m.finish(rowsKept, bytesIn)
	result["batch_id"] = cfg.BatchID
	result["language"] = "go"
	result["source_table"] = cfg.SourceTable
	result["target_table"] = cfg.TargetTable
	result["row_count"] = rowsKept
	result["rows_in"] = rowsIn
	result["rows_dropped"] = rowsDropped
	result["rows_kept"] = rowsKept
	result["mart_rows"] = int64(len(agg))
	result["read_elapsed_s"] = round3(readS)
	result["transform_elapsed_s"] = round3(transformS)
	result["write_elapsed_s"] = round3(writeS)
	if transformS > 0 && rowsIn > 0 {
		result["transform_rows_per_s"] = int64(float64(rowsIn) / transformS)
	}
	logger.InfoContext(actx, "transform finished",
		"rows_in", rowsIn, "dropped", rowsDropped, "mart_rows", len(agg),
		"transform_s", result["transform_elapsed_s"])
	return result, nil
}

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
	if !datePrefixRe.MatchString(orderTS) {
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
	if !currencyRe.MatchString(cur) {
		return "", 0, false
	}
	if country == "" || country == `\N` {
		return "", 0, false
	}
	key := orderTS[:10] + "\t" + country + "\t" + status + "\t" + cur
	return key, cents, true
}

func parseCents(amount string) (int64, bool) {
	if amount == "" || amount == `\N` || !amountRe.MatchString(amount) {
		return 0, false
	}
	neg := amount[0] == '-'
	digits := strings.ReplaceAll(amount, ".", "")
	if neg {
		digits = digits[1:]
	}
	v, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return 0, false
	}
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
