/**
 * TypeScript TaskHandlers for the Python Dags `orders_elt_pipeline` and
 * `ingest_bench`. The Python files declare the graph with
 * @task.stub(queue="typescript"); NodeCoordinator finds this packed
 * bundle.min.mjs in the `ts-task-handlers` Dag bundle and runs one Node
 * process per task instance.
 */
import { Transform, Writable } from "node:stream";
import { createGzip } from "node:zlib";
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  S3Client,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import { pipeline } from "node:stream/promises";
import { readFileSync } from "node:fs";
import { Bundle, TaskHandler, getClient, getContext } from "@apache-airflow/ts-sdk";
import pg from "pg";
import { from as copyFrom, to as copyTo } from "pg-copy-streams";

/** Exactly the keys plan_batch returns. */
interface BatchConfig {
  batch_id: string;
  source_table: string;
  target_table: string;
  conn_id: string;
}

const FIELDS_PER_ROW = 8;
const TAB = 0x09;
const NL = 0x0a;
const FLUSH_BYTES = 1 << 20;
const EMPTY = Buffer.alloc(0);

/**
 * The shared per-row step: check the field count, append "\t<batch_id>",
 * count the row. COPY chunks are not row-aligned, so a partial trailing row is
 * carried into the next chunk.
 */
class AppendBatchId extends Transform {
  rows = 0;
  bytesIn = 0;
  private carry: Buffer = Buffer.alloc(0);
  private readonly suffix: Buffer;

  constructor(batchId: string) {
    super();
    this.suffix = Buffer.from(`\t${batchId}\n`);
  }

  // Output is batched into ~1 MiB writes, like the Go/Java/Python handlers;
  // pg-copy-streams emits one chunk per row, and pushing each one would send
  // one CopyData message per row.
  private out: Buffer = Buffer.allocUnsafe(FLUSH_BYTES * 2);
  private outLen = 0;

  override _transform(chunk: Buffer, _enc: BufferEncoding, cb: (err?: Error | null) => void): void {
    this.bytesIn += chunk.length;
    const buf = this.carry.length ? Buffer.concat([this.carry, chunk]) : chunk;
    let lineStart = 0;
    let tabs = 0;
    for (let i = 0; i < buf.length; i++) {
      const b = buf[i];
      if (b === TAB) {
        tabs++;
      } else if (b === NL) {
        if (tabs + 1 !== FIELDS_PER_ROW) {
          cb(new Error(`row ${this.rows + 1} has ${tabs + 1} fields, want ${FIELDS_PER_ROW}`));
          return;
        }
        const need = i - lineStart + this.suffix.length;
        if (this.outLen + need > this.out.length) this.flushOut(need);
        this.outLen += buf.copy(this.out, this.outLen, lineStart, i);
        this.outLen += this.suffix.copy(this.out, this.outLen);
        this.rows++;
        lineStart = i + 1;
        tabs = 0;
      }
    }
    this.carry = lineStart < buf.length ? Buffer.from(buf.subarray(lineStart)) : EMPTY;
    if (this.outLen >= FLUSH_BYTES) this.flushOut(0);
    cb();
  }

  override _flush(cb: (err?: Error | null) => void): void {
    if (this.carry.length) {
      cb(new Error("truncated row at end of stream"));
      return;
    }
    this.flushOut(0);
    cb();
  }

  /** Push what is buffered; make sure the next buffer can hold `need` bytes. */
  private flushOut(need: number): void {
    if (this.outLen) this.push(this.out.subarray(0, this.outLen));
    this.out = Buffer.allocUnsafe(Math.max(FLUSH_BYTES * 2, need));
    this.outLen = 0;
  }
}

function quoteIdent(dotted: string): string {
  return dotted
    .split(".")
    .map((p) => `"${p.replaceAll('"', '""')}"`)
    .join(".");
}

async function ingest({ cfg }: { cfg: BatchConfig }) {
  const m = startMetrics();
  const conn = await getClient().getConnectionOrThrow(cfg.conn_id);
  const pgcfg = {
    host: conn.host ?? undefined,
    port: conn.port ?? undefined,
    database: conn.schema ?? undefined,
    user: conn.login ?? undefined,
    password: conn.password ?? undefined,
  };
  const src = new pg.Client(pgcfg);
  const dst = new pg.Client(pgcfg);
  await src.connect();
  await dst.connect();
  const step = new AppendBatchId(cfg.batch_id);
  try {
    await dst.query("BEGIN");
    await dst.query(`TRUNCATE ${quoteIdent(cfg.target_table)}`);
    await pipeline(
      src.query(copyTo(`COPY ${quoteIdent(cfg.source_table)} TO STDOUT`)),
      step,
      dst.query(copyFrom(`COPY ${quoteIdent(cfg.target_table)} FROM STDIN`)),
    );
    await dst.query("COMMIT");
  } catch (e) {
    await dst.query("ROLLBACK").catch(() => undefined);
    throw e;
  } finally {
    await src.end();
    await dst.end();
  }
  console.log(`ingest finished task=${getContext().taskId} rows=${step.rows}`);
  return {
    ...m.finish(step.rows, step.bytesIn),
    batch_id: cfg.batch_id,
    language: "ts",
    source_table: cfg.source_table,
    target_table: cfg.target_table,
    row_count: step.rows,
  };
}

/** Exactly the keys plan_s3_batch returns. */
interface S3BatchConfig {
  batch_id: string;
  source_table: string;
  conn_id: string;
  s3_conn_id: string;
  bucket: string;
  key: string;
}

const PART_SIZE = 8 << 20; // 8 MiB multipart parts, same in every language
const GZIP_LEVEL = 6;

/** Collects compressed bytes and uploads each full 8 MiB as one part, sequentially. */
class PartUploader extends Writable {
  parts: { PartNumber: number; ETag: string }[] = [];
  bytesOut = 0;
  private chunks: Buffer[] = [];
  private buffered = 0;

  constructor(
    private readonly s3: S3Client,
    private readonly bucket: string,
    private readonly key: string,
    private readonly uploadId: string,
  ) {
    super();
  }

  override _write(chunk: Buffer, _enc: BufferEncoding, cb: (err?: Error | null) => void): void {
    this.chunks.push(chunk);
    this.buffered += chunk.length;
    if (this.buffered < PART_SIZE) {
      cb();
      return;
    }
    this.drainFull().then(() => cb(), cb);
  }

  override _final(cb: (err?: Error | null) => void): void {
    const rest = Buffer.concat(this.chunks);
    this.chunks = [];
    this.buffered = 0;
    if (rest.length === 0 && this.parts.length > 0) {
      cb();
      return;
    }
    this.uploadPart(rest).then(() => cb(), cb);
  }

  private async drainFull(): Promise<void> {
    let all = Buffer.concat(this.chunks);
    while (all.length >= PART_SIZE) {
      await this.uploadPart(all.subarray(0, PART_SIZE));
      all = all.subarray(PART_SIZE);
    }
    this.chunks = all.length ? [Buffer.from(all)] : [];
    this.buffered = all.length;
  }

  private async uploadPart(body: Buffer): Promise<void> {
    const PartNumber = this.parts.length + 1;
    const res = await this.s3.send(
      new UploadPartCommand({
        Bucket: this.bucket,
        Key: this.key,
        UploadId: this.uploadId,
        PartNumber,
        Body: body,
        ContentLength: body.length,
      }),
    );
    this.parts.push({ PartNumber, ETag: res.ETag! });
    this.bytesOut += body.length;
  }
}

/** Builds a client from an Airflow "aws" connection; extra arrives as a JSON string. */
async function s3ClientFor(connId: string): Promise<S3Client> {
  const conn = await getClient().getConnectionOrThrow(connId);
  const extra = conn.extra ? (JSON.parse(conn.extra) as Record<string, string>) : {};
  return new S3Client({
    region: extra.region_name ?? "us-east-1",
    endpoint: extra.endpoint_url,
    forcePathStyle: true,
    credentials: { accessKeyId: conn.login ?? "", secretAccessKey: conn.password ?? "" },
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
  });
}

/** COPY src TO STDOUT -> shared per-row step -> gzip(6) -> sequential 8 MiB multipart upload. */
async function ingestS3({ cfg }: { cfg: S3BatchConfig }) {
  const m = startMetrics();
  const s3 = await s3ClientFor(cfg.s3_conn_id);
  const pgConn = await getClient().getConnectionOrThrow(cfg.conn_id);
  const src = new pg.Client({
    host: pgConn.host ?? undefined,
    port: pgConn.port ?? undefined,
    database: pgConn.schema ?? undefined,
    user: pgConn.login ?? undefined,
    password: pgConn.password ?? undefined,
  });
  await src.connect();
  const { UploadId } = await s3.send(
    new CreateMultipartUploadCommand({ Bucket: cfg.bucket, Key: cfg.key, ContentType: "application/gzip" }),
  );
  const step = new AppendBatchId(cfg.batch_id);
  const up = new PartUploader(s3, cfg.bucket, cfg.key, UploadId!);
  try {
    await pipeline(
      src.query(copyTo(`COPY ${quoteIdent(cfg.source_table)} TO STDOUT`)),
      step,
      createGzip({ level: GZIP_LEVEL }),
      up,
    );
    await s3.send(
      new CompleteMultipartUploadCommand({
        Bucket: cfg.bucket,
        Key: cfg.key,
        UploadId,
        MultipartUpload: { Parts: up.parts },
      }),
    );
  } catch (e) {
    await s3
      .send(new AbortMultipartUploadCommand({ Bucket: cfg.bucket, Key: cfg.key, UploadId }))
      .catch(() => undefined);
    throw e;
  } finally {
    await src.end();
    s3.destroy();
  }
  return {
    ...m.finish(step.rows, step.bytesIn),
    batch_id: cfg.batch_id,
    language: "ts",
    source_table: cfg.source_table,
    target: `s3://${cfg.bucket}/${cfg.key}`,
    row_count: step.rows,
    bytes_out: up.bytesOut,
    parts: up.parts.length,
  };
}

/** Measures pure task startup: coordinator spawn + Node start + SDK handshake. */
async function noop() {
  return { ...startMetrics().finish(0, 0), language: "ts" };
}

// --- transform benchmark: parse/clean/aggregate with integer cents ------------

const VALID_STATUS = new Set(["placed", "paid", "shipped", "delivered", "returned", "cancelled"]);
const CURRENCY_RE = /^[A-Z]{3}$/;
const AMOUNT_RE = /^-?\d+\.\d{2}$/;
const DATE_PREFIX_RE = /^\d{4}-\d{2}-\d{2}/;
const PG_NULL = "\\N";

function parseCents(amount: string): number | null {
  if (!amount || amount === PG_NULL || !AMOUNT_RE.test(amount)) return null;
  const neg = amount[0] === "-";
  const digits = amount.replace(".", "").slice(neg ? 1 : 0);
  if (!/^\d+$/.test(digits)) return null;
  const v = Number(digits); // integer string → exact for amounts in our range
  return neg ? -v : v;
}

function centsToRevenue(cents: number): string {
  const sign = cents < 0 ? "-" : "";
  const abs = Math.abs(cents);
  return `${sign}${Math.floor(abs / 100)}.${String(abs % 100).padStart(2, "0")}`;
}

/** Keep-filter matching dbt transform_bench/stg_orders_clean. */
function keepAndKey(line: string): { key: string; cents: number } | null {
  const fields = line.split("\t");
  if (fields.length !== FIELDS_PER_ROW) return null;
  const [orderId, customerId, orderTs, status, amount, currency, country] = fields;
  if (!/^\d+$/.test(orderId) || Number(orderId) <= 0) return null;
  if (!/^\d+$/.test(customerId) || Number(customerId) <= 0) return null;
  if (!DATE_PREFIX_RE.test(orderTs)) return null;
  if (!VALID_STATUS.has(status)) return null;
  const cents = parseCents(amount);
  if (cents === null || cents <= 0) return null;
  const cur = currency.trim().toUpperCase();
  if (!CURRENCY_RE.test(cur)) return null;
  if (!country || country === PG_NULL) return null;
  return { key: `${orderTs.slice(0, 10)}\t${country}\t${status}\t${cur}`, cents };
}

/**
 * COPY source → memory → parse/clean/aggregate (integer cents) → COPY mart.
 * Phases timed separately. Single-threaded; no dataframe libraries.
 */
async function transform({ cfg }: { cfg: BatchConfig }) {
  const m = startMetrics();
  const conn = await getClient().getConnectionOrThrow(cfg.conn_id);
  const pgcfg = {
    host: conn.host ?? undefined,
    port: conn.port ?? undefined,
    database: conn.schema ?? undefined,
    user: conn.login ?? undefined,
    password: conn.password ?? undefined,
  };
  const src = new pg.Client(pgcfg);
  const dst = new pg.Client(pgcfg);
  await src.connect();
  await dst.connect();

  let readS = 0;
  let transformS = 0;
  let writeS = 0;
  let rowsIn = 0;
  let rowsDropped = 0;
  let bytesIn = 0;
  const agg = new Map<string, { count: number; cents: number }>();

  try {
    // --- read ------------------------------------------------------------
    const t0 = process.hrtime.bigint();
    const chunks: Buffer[] = [];
    await new Promise<void>((resolve, reject) => {
      const stream = src.query(copyTo(`COPY ${quoteIdent(cfg.source_table)} TO STDOUT`));
      stream.on("data", (c: Buffer) => chunks.push(c));
      stream.on("error", reject);
      stream.on("end", () => resolve());
    });
    const raw = Buffer.concat(chunks);
    bytesIn = raw.length;
    readS = Number(process.hrtime.bigint() - t0) / 1e9;

    // --- transform -------------------------------------------------------
    const t1 = process.hrtime.bigint();
    let start = 0;
    while (start < raw.length) {
      let end = start;
      while (end < raw.length && raw[end] !== NL) end++;
      if (end >= raw.length) throw new Error("truncated row at end of stream");
      const line = raw.subarray(start, end).toString("utf8");
      start = end + 1;
      rowsIn++;
      const parsed = keepAndKey(line);
      if (!parsed) {
        rowsDropped++;
        continue;
      }
      const cell = agg.get(parsed.key);
      if (cell) {
        cell.count++;
        cell.cents += parsed.cents;
      } else {
        agg.set(parsed.key, { count: 1, cents: parsed.cents });
      }
    }
    transformS = Number(process.hrtime.bigint() - t1) / 1e9;

    // --- write -----------------------------------------------------------
    const t2 = process.hrtime.bigint();
    await dst.query("BEGIN");
    await dst.query(`TRUNCATE ${quoteIdent(cfg.target_table)}`);
    const keys = [...agg.keys()].sort();
    const parts: string[] = [];
    for (const key of keys) {
      const cell = agg.get(key)!;
      parts.push(`${cfg.batch_id}\t${key}\t${cell.count}\t${centsToRevenue(cell.cents)}`);
    }
    const payload = parts.length ? Buffer.from(parts.join("\n") + "\n") : Buffer.alloc(0);
    const copyStream = dst.query(copyFrom(`COPY ${quoteIdent(cfg.target_table)} FROM STDIN`));
    await new Promise<void>((resolve, reject) => {
      copyStream.on("error", reject);
      copyStream.on("finish", () => resolve());
      if (payload.length) copyStream.write(payload);
      copyStream.end();
    });
    await dst.query("COMMIT");
    writeS = Number(process.hrtime.bigint() - t2) / 1e9;
  } catch (e) {
    await dst.query("ROLLBACK").catch(() => undefined);
    throw e;
  } finally {
    await src.end();
    await dst.end();
  }

  const rowsKept = rowsIn - rowsDropped;
  const out: Record<string, unknown> = {
    ...m.finish(rowsKept, bytesIn),
    batch_id: cfg.batch_id,
    language: "ts",
    source_table: cfg.source_table,
    target_table: cfg.target_table,
    row_count: rowsKept,
    rows_in: rowsIn,
    rows_dropped: rowsDropped,
    rows_kept: rowsKept,
    mart_rows: agg.size,
    read_elapsed_s: round3(readS),
    transform_elapsed_s: round3(transformS),
    write_elapsed_s: round3(writeS),
  };
  if (transformS > 0 && rowsIn > 0) out.transform_rows_per_s = Math.floor(rowsIn / transformS);
  console.log(
    `transform finished task=${getContext().taskId} rows_in=${rowsIn} dropped=${rowsDropped} mart=${agg.size}`,
  );
  return out;
}

// --- metrics, read the same way in every language from /proc/self ----------

const CLK_TCK = 100; // USER_HZ on Linux

function statFields(): string[] {
  const s = readFileSync("/proc/self/stat", "utf8");
  return s.slice(s.lastIndexOf(")") + 2).trim().split(/\s+/);
}
function procCpu(): number {
  const f = statFields();
  return (Number(f[11]) + Number(f[12])) / CLK_TCK;
}
function processAge(): number {
  const up = Number(readFileSync("/proc/uptime", "utf8").split(/\s+/)[0]);
  return up - Number(statFields()[19]) / CLK_TCK;
}
function vmHwmKb(): number {
  const line = readFileSync("/proc/self/status", "utf8")
    .split("\n")
    .find((l) => l.startsWith("VmHWM:"));
  return line ? Number(line.split(/\s+/)[1]) : 0;
}
const round3 = (v: number) => Math.round(v * 1000) / 1000;

function startMetrics() {
  const wallStart = process.hrtime.bigint();
  const cpuStart = procCpu();
  const age = processAge();
  return {
    finish(rows: number, bytesIn: number) {
      const elapsed = Number(process.hrtime.bigint() - wallStart) / 1e9;
      const cpuEnd = procCpu();
      const out: Record<string, number> = {
        handler_elapsed_s: round3(elapsed),
        process_age_at_start_s: round3(age),
        cpu_handler_s: round3(cpuEnd - cpuStart),
        cpu_process_total_s: round3(cpuEnd),
        peak_rss_mb: round3(vmHwmKb() / 1024),
        bytes_in: bytesIn,
      };
      if (elapsed > 0 && rows > 0) out.rows_per_s = Math.floor(rows / elapsed);
      return out;
    },
  };
}

const bundle = new Bundle();
bundle.register(new TaskHandler("orders_elt_pipeline", "ingest_ts", ingest));
bundle.register(new TaskHandler("ingest_bench", "ingest_ts", ingest));
bundle.register(new TaskHandler("ingest_bench", "noop_ts", noop));
bundle.register(new TaskHandler("ingest_bench_s3", "ingest_s3_ts", ingestS3));
bundle.register(new TaskHandler("ingest_bench_s3", "noop_ts", noop));
bundle.register(new TaskHandler("transform_bench", "transform_ts", transform));
bundle.register(new TaskHandler("transform_bench", "noop_ts", noop));
await bundle.serve();
