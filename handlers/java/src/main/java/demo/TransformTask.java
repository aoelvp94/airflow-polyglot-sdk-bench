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
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.InputTask;
import org.apache.airflow.sdk.TaskInput;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyIn;
import org.postgresql.copy.CopyManager;
import org.postgresql.copy.CopyOut;

/**
 * Transform benchmark: stream COPY source → parse/clean/aggregate (integer cents)
 * → COPY mart. Single-threaded; no full-buffer of source rows; no dataframe libs.
 * Keep-filter matches dbt transform_bench models.
 */
public class TransformTask implements InputTask<TransformTask.Input> {
  private static final int FIELDS_PER_ROW = 8;
  private static final Set<String> VALID_STATUS =
      Set.of("placed", "paid", "shipped", "delivered", "returned", "cancelled");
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
    double transformS;
    double writeS;
    Map<String, Cell> agg = new HashMap<>();

    try (Connection src = DriverManager.getConnection(url, props);
         Connection dst = DriverManager.getConnection(url, props)) {
      // --- stream + aggregate: one CopyData row at a time -----------------
      long t0 = System.nanoTime();
      CopyManager srcCopy = src.unwrap(PGConnection.class).getCopyAPI();
      CopyOut out = srcCopy.copyOut("COPY " + IngestTask.quoteIdent(cfg.sourceTable) + " TO STDOUT");
      byte[] row;
      while ((row = out.readFromCopy()) != null) {
        bytesIn += row.length;
        int len = row.length;
        if (len == 0 || row[len - 1] != '\n') {
          throw new IllegalStateException("truncated row at end of stream");
        }
        rowsIn++;
        String line = new String(row, 0, len - 1, StandardCharsets.UTF_8);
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
      transformS = (System.nanoTime() - t0) / 1e9;

      // --- write ---------------------------------------------------------
      long t1 = System.nanoTime();
      dst.setAutoCommit(false);
      try (Statement st = dst.createStatement()) {
        st.execute("TRUNCATE " + IngestTask.quoteIdent(cfg.targetTable));
      }
      CopyManager dstCopy = dst.unwrap(PGConnection.class).getCopyAPI();
      CopyIn in = dstCopy.copyIn("COPY " + IngestTask.quoteIdent(cfg.targetTable) + " FROM STDIN");
      List<String> keys = new ArrayList<>(agg.keySet());
      Collections.sort(keys);
      StringBuilder sb = new StringBuilder(Math.max(64, keys.size() * 48));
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
      writeS = (System.nanoTime() - t1) / 1e9;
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
    result.put("read_elapsed_s", null);
    result.put("transform_elapsed_s", round3(transformS));
    result.put("write_elapsed_s", round3(writeS));
    result.put("stream_mode", "copy_row_stream");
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
    if (!isYmdPrefix(orderTs)) return null;
    if (!VALID_STATUS.contains(status)) return null;
    Long cents = parseCents(amount);
    if (cents == null || cents <= 0) return null;
    String cur = currency.trim().toUpperCase();
    if (cur.length() != 3 || !isAlpha(cur)) return null;
    if (country.isEmpty() || NULL.equals(country)) return null;
    String key = orderTs.substring(0, 10) + "\t" + country + "\t" + status + "\t" + cur;
    return new Object[] {key, cents};
  }

  static boolean isYmdPrefix(String s) {
    if (s.length() < 10 || s.charAt(4) != '-' || s.charAt(7) != '-') return false;
    for (int i : new int[] {0, 1, 2, 3, 5, 6, 8, 9}) {
      char c = s.charAt(i);
      if (c < '0' || c > '9') return false;
    }
    return true;
  }

  static boolean isAlpha(String s) {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z'))) return false;
    }
    return true;
  }

  static Long parseCents(String amount) {
    if (amount == null || amount.isEmpty() || NULL.equals(amount)) return null;
    boolean neg = amount.charAt(0) == '-';
    String body = neg ? amount.substring(1) : amount;
    int dot = body.indexOf('.');
    if (dot < 0 || body.length() - dot - 1 != 2) return null;
    try {
      long whole = Long.parseLong(body.substring(0, dot));
      long frac = Long.parseLong(body.substring(dot + 1));
      long v = whole * 100 + frac;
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
