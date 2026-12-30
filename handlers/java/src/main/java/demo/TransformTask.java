package demo;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.InputTask;
import org.apache.airflow.sdk.TaskInput;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyIn;
import org.postgresql.copy.CopyManager;
import org.postgresql.copy.CopyOut;

/**
 * Transform benchmark handler: COPY source into memory → parse/clean/aggregate
 * with integer cents → COPY mart. Phases timed separately. Single-threaded;
 * no dataframe libraries. Keep-filter matches dbt transform_bench models.
 */
public class TransformTask implements InputTask<TransformTask.Input> {
  private static final int FIELDS_PER_ROW = 8;
  private static final Set<String> VALID_STATUS =
      Set.of("placed", "paid", "shipped", "delivered", "returned", "cancelled");
  private static final Pattern CURRENCY_RE = Pattern.compile("^[A-Z]{3}$");
  private static final Pattern AMOUNT_RE = Pattern.compile("^-?\\d+\\.\\d{2}$");
  private static final Pattern DATE_PREFIX_RE = Pattern.compile("^\\d{4}-\\d{2}-\\d{2}");
  private static final String NULL = "\\N";

  public static class Input implements TaskInput {
    public IngestTask.BatchConfig cfg;
  }

  private static final class Cell {
    long count;
    long cents;
  }

  @Override
  public void execute(Context context, Client client, Input input) throws Exception {
    IngestTask.BatchConfig cfg = input.cfg;
    Metrics m = Metrics.start();

    org.apache.airflow.sdk.Connection conn = client.getConnection(cfg.connId);
    String url = "jdbc:postgresql://" + conn.host + ":" + conn.port + "/" + conn.schema;
    Properties props = new Properties();
    props.setProperty("user", conn.login);
    props.setProperty("password", conn.password);

    long rowsIn = 0;
    long rowsDropped = 0;
    long bytesIn = 0;
    double readS;
    double transformS;
    double writeS;
    Map<String, Cell> agg = new HashMap<>();

    try (Connection src = DriverManager.getConnection(url, props);
         Connection dst = DriverManager.getConnection(url, props)) {
      // --- read ----------------------------------------------------------
      long t0 = System.nanoTime();
      CopyManager srcCopy = src.unwrap(PGConnection.class).getCopyAPI();
      CopyOut out = srcCopy.copyOut("COPY " + IngestTask.quoteIdent(cfg.sourceTable) + " TO STDOUT");
      // Accumulate all CopyData messages into one buffer.
      java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream(1 << 20);
      byte[] row;
      while ((row = out.readFromCopy()) != null) {
        bos.write(row);
      }
      byte[] raw = bos.toByteArray();
      bytesIn = raw.length;
      readS = (System.nanoTime() - t0) / 1e9;

      // --- transform -----------------------------------------------------
      long t1 = System.nanoTime();
      int start = 0;
      while (start < raw.length) {
        int end = start;
        while (end < raw.length && raw[end] != '\n') end++;
        if (end >= raw.length) {
          throw new IllegalStateException("truncated row at end of stream");
        }
        String line = new String(raw, start, end - start, StandardCharsets.UTF_8);
        start = end + 1;
        rowsIn++;
        Object[] parsed = keepAndKey(line);
        if (parsed == null) {
          rowsDropped++;
          continue;
        }
        String key = (String) parsed[0];
        long cents = (Long) parsed[1];
        Cell cell = agg.get(key);
        if (cell == null) {
          cell = new Cell();
          agg.put(key, cell);
        }
        cell.count++;
        cell.cents += cents;
      }
      transformS = (System.nanoTime() - t1) / 1e9;

      // --- write ---------------------------------------------------------
      long t2 = System.nanoTime();
      dst.setAutoCommit(false);
      try (Statement st = dst.createStatement()) {
        st.execute("TRUNCATE " + IngestTask.quoteIdent(cfg.targetTable));
      }
      CopyManager dstCopy = dst.unwrap(PGConnection.class).getCopyAPI();
      CopyIn in = dstCopy.copyIn("COPY " + IngestTask.quoteIdent(cfg.targetTable) + " FROM STDIN");
      List<String> keys = new ArrayList<>(agg.keySet());
      Collections.sort(keys);
      StringBuilder sb = new StringBuilder(keys.size() * 64);
      for (String key : keys) {
        Cell cell = agg.get(key);
        sb.append(cfg.batchId).append('\t').append(key).append('\t')
            .append(cell.count).append('\t').append(centsToRevenue(cell.cents)).append('\n');
      }
      byte[] payload = sb.toString().getBytes(StandardCharsets.UTF_8);
      if (payload.length > 0) {
        in.writeToCopy(payload, 0, payload.length);
      }
      in.endCopy();
      dst.commit();
      writeS = (System.nanoTime() - t2) / 1e9;
    }

    long rowsKept = rowsIn - rowsDropped;
    Map<String, Object> result = m.finish(rowsKept, bytesIn);
    result.put("batch_id", cfg.batchId);
    result.put("language", "java");
    result.put("source_table", cfg.sourceTable);
    result.put("target_table", cfg.targetTable);
    result.put("row_count", rowsKept);
    result.put("rows_in", rowsIn);
    result.put("rows_dropped", rowsDropped);
    result.put("rows_kept", rowsKept);
    result.put("mart_rows", (long) agg.size());
    result.put("read_elapsed_s", round3(readS));
    result.put("transform_elapsed_s", round3(transformS));
    result.put("write_elapsed_s", round3(writeS));
    if (transformS > 0 && rowsIn > 0) {
      result.put("transform_rows_per_s", (long) (rowsIn / transformS));
    }
    client.setXCom("return_value", result);
  }

  /** @return Object[]{key, cents} or null if dropped */
  static Object[] keepAndKey(String line) {
    String[] fields = line.split("\t", -1);
    if (fields.length != FIELDS_PER_ROW) return null;
    String orderId = fields[0];
    String customerId = fields[1];
    String orderTs = fields[2];
    String status = fields[3];
    String amount = fields[4];
    String currency = fields[5];
    String country = fields[6];
    try {
      if (Long.parseLong(orderId) <= 0) return null;
      if (Long.parseLong(customerId) <= 0) return null;
    } catch (NumberFormatException e) {
      return null;
    }
    if (!DATE_PREFIX_RE.matcher(orderTs).find()) return null;
    if (!VALID_STATUS.contains(status)) return null;
    Long cents = parseCents(amount);
    if (cents == null || cents <= 0) return null;
    String cur = currency.trim().toUpperCase();
    if (!CURRENCY_RE.matcher(cur).matches()) return null;
    if (country.isEmpty() || NULL.equals(country)) return null;
    String key = orderTs.substring(0, 10) + "\t" + country + "\t" + status + "\t" + cur;
    return new Object[] {key, cents};
  }

  static Long parseCents(String amount) {
    if (amount == null || amount.isEmpty() || NULL.equals(amount)) return null;
    if (!AMOUNT_RE.matcher(amount).matches()) return null;
    boolean neg = amount.charAt(0) == '-';
    String digits = amount.replace(".", "");
    if (neg) digits = digits.substring(1);
    try {
      long v = Long.parseLong(digits);
      return neg ? -v : v;
    } catch (NumberFormatException e) {
      return null;
    }
  }

  static String centsToRevenue(long cents) {
    String sign = "";
    if (cents < 0) {
      sign = "-";
      cents = -cents;
    }
    return sign + (cents / 100) + "." + String.format("%02d", cents % 100);
  }

  private static double round3(double v) {
    return Math.round(v * 1000.0) / 1000.0;
  }
}
