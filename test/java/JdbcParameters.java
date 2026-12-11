import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Properties;

/**
 * Prepared statements with ? parameters through the Arrow Flight SQL JDBC driver.
 *
 * <p>Run by jdbc_integration_test.go as a single source file with only the driver on the class
 * path. Prints one line per check and exits with 1 if any failed.
 */
public class JdbcParameters {
  private interface Check {
    void run() throws Exception;
  }

  private interface Binder {
    void bind(PreparedStatement statement) throws SQLException;
  }

  private static Connection connection;
  private static int failures;

  public static void main(String[] args) throws Exception {
    Properties login = new Properties();
    login.put("user", System.getenv("DUCKFLIGHT_USER"));
    login.put("password", System.getenv("DUCKFLIGHT_PASSWORD"));
    connection =
        DriverManager.getConnection(
            "jdbc:arrow-flight-sql://127.0.0.1:"
                + System.getenv("DUCKFLIGHT_PORT")
                + "/?useEncryption=false",
            login);
    System.out.println("driver " + connection.getMetaData().getDriverVersion());

    try (Statement s = connection.createStatement()) {
      s.execute(
          "CREATE OR REPLACE TABLE jdbc_params (id INTEGER, big BIGINT, name VARCHAR,"
              + " price DECIMAL(10,2), amount DECIMAL(38,9), ratio DOUBLE, day DATE, ts TIMESTAMP,"
              + " atz TIMESTAMPTZ, tm TIME, ok BOOLEAN, data BLOB, key UUID, total HUGEINT)");
    }

    check("INSERT of every type", JdbcParameters::insertEveryType);
    check("INSERT of NULL in every type", JdbcParameters::insertNulls);
    check("INSERT again and as a batch", JdbcParameters::insertAgain);
    check("SELECT again with other values", JdbcParameters::selectAgain);
    check("SELECT by every type", JdbcParameters::selectByEveryType);
    check("numbers that don't match the column's type", JdbcParameters::otherNumbers);
    check("UPDATE", JdbcParameters::update);
    check("DELETE", JdbcParameters::delete);
    check("parameters of unknown type", JdbcParameters::unknownTypes);
    check("documented workarounds", JdbcParameters::documentedWorkarounds);
    check("values that would be changed are refused", JdbcParameters::refused);

    connection.close();
    if (failures > 0) {
      System.out.println(failures + " failed");
      System.exit(1);
    }
  }

  private static void insertEveryType() throws SQLException {
    equal(
        "1",
        execute(
            "INSERT INTO jdbc_params VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            p -> {
              p.setInt(1, 1);
              p.setLong(2, 1L << 60);
              p.setString(3, "it's český?");
              p.setBigDecimal(4, new BigDecimal("12.5"));
              p.setBigDecimal(5, new BigDecimal("124567900.123457"));
              p.setDouble(6, 1.25);
              p.setDate(7, Date.valueOf("2024-02-29"));
              p.setTimestamp(8, Timestamp.valueOf("2024-07-01 12:34:56.789"));
              p.setString(9, "2024-07-01T12:34:56.789+02:00");
              p.setTime(10, Time.valueOf("01:02:03"));
              p.setBoolean(11, true);
              p.setBytes(12, new byte[] {0, (byte) 0xff});
              p.setString(13, "00000000-0000-0000-0000-000000000001");
              p.setLong(14, 99);
            }));
    // Compared as text, so that nothing the driver does on the way back can hide a difference.
    equal(
        "1|1152921504606846976|it's český?|12.50|124567900.123457000|1.25|2024-02-29"
            + "|2024-07-01 12:34:56.789|1719830096789|01:02:03|true|00FF"
            + "|00000000-0000-0000-0000-000000000001|99",
        execute(
            "SELECT id, big, name, price::VARCHAR, amount::VARCHAR, ratio, day::VARCHAR, ts::VARCHAR,"
                + " epoch_ms(atz), tm::VARCHAR, ok, hex(data), key::VARCHAR, total::VARCHAR"
                + " FROM jdbc_params",
            p -> {}));
  }

  private static void insertNulls() throws SQLException {
    equal(
        "1",
        execute(
            "INSERT INTO jdbc_params VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            p -> {
              p.setInt(1, 2);
              for (int i = 2; i <= 14; i++) {
                p.setNull(i, Types.NULL);
              }
            }));
    equal(
        "2",
        execute(
            "SELECT id FROM jdbc_params WHERE coalesce(big::VARCHAR, name, price::VARCHAR,"
                + " amount::VARCHAR, ratio::VARCHAR, day::VARCHAR, ts::VARCHAR, atz::VARCHAR,"
                + " tm::VARCHAR, ok::VARCHAR, hex(data), key::VARCHAR, total::VARCHAR) IS NULL",
            p -> {}));
  }

  private static void insertAgain() throws SQLException {
    try (PreparedStatement p =
        connection.prepareStatement("INSERT INTO jdbc_params (id, name) VALUES (?, ?)")) {
      for (int i = 10; i < 12; i++) {
        p.setInt(1, i);
        p.setString(2, "n" + i);
        equal("1", String.valueOf(p.executeUpdate()));
      }
      for (int i = 12; i < 15; i++) {
        p.setInt(1, i);
        p.setString(2, "n" + i);
        p.addBatch();
      }
      // The driver reports one count for the whole batch.
      equal("3", String.valueOf(p.executeBatch()[0]));
    }
    equal(
        "10|n10;11|n11;12|n12;13|n13;14|n14",
        execute("SELECT id, name FROM jdbc_params WHERE id >= 10 ORDER BY id", p -> {}));
  }

  private static void selectAgain() throws SQLException {
    try (PreparedStatement p =
        connection.prepareStatement("SELECT name FROM jdbc_params WHERE id = ?")) {
      for (int i = 10; i < 15; i++) {
        p.setInt(1, i);
        equal("n" + i, rows(p.executeQuery()));
      }
      p.setNull(1, Types.INTEGER);
      equal("", rows(p.executeQuery()));
      p.setInt(1, 10);
      equal("n10", rows(p.executeQuery()));
    }
  }

  private static void selectByEveryType() throws SQLException {
    String where = "SELECT id FROM jdbc_params WHERE ";
    equal("1", execute(where + "big = ?", p -> p.setLong(1, 1L << 60)));
    equal("1", execute(where + "name LIKE ?", p -> p.setString(1, "%český_")));
    equal("1", execute(where + "price = ?", p -> p.setBigDecimal(1, new BigDecimal("12.500"))));
    equal(
        "1",
        execute(where + "amount = ?", p -> p.setBigDecimal(1, new BigDecimal("124567900.123457"))));
    equal("1", execute(where + "day = ?", p -> p.setDate(1, Date.valueOf("2024-02-29"))));
    equal(
        "1",
        execute(
            where + "ts BETWEEN ? AND ?",
            p -> {
              p.setTimestamp(1, Timestamp.valueOf("2024-07-01 12:34:56.789"));
              p.setTimestamp(2, Timestamp.valueOf("2024-07-01 12:34:56.789"));
            }));
    equal("1", execute(where + "atz = ?", p -> p.setString(1, "2024-07-01 10:34:56.789Z")));
    equal("1", execute(where + "ok = ?", p -> p.setBoolean(1, true)));
    equal(
        "1",
        execute(where + "key = ?", p -> p.setString(1, "00000000-0000-0000-0000-000000000001")));
    equal("10", execute(where + "id > 2 ORDER BY id LIMIT ?", p -> p.setInt(1, 1)));
  }

  private static void otherNumbers() throws SQLException {
    String price = "SELECT id FROM jdbc_params WHERE price > ?";
    equal("1", execute(price, p -> p.setInt(1, 12)));
    equal("1", execute(price, p -> p.setDouble(1, 12.499)));
    equal("", execute(price, p -> p.setBigDecimal(1, new BigDecimal("12.501"))));
    equal("", execute(price, p -> p.setLong(1, 1L << 50)));
    equal("1", execute("SELECT id FROM jdbc_params WHERE total = ?", p -> p.setLong(1, 99)));
    // Too large for the INTEGER column: it must not be cut to 32 bits.
    equal(
        "7",
        execute("SELECT count(*) FROM jdbc_params WHERE id < ?", p -> p.setLong(1, 5_000_000_000L)));
  }

  private static void update() throws SQLException {
    equal(
        "2",
        execute(
            "UPDATE jdbc_params SET name = ?, price = ? WHERE id IN (?, ?)",
            p -> {
              p.setString(1, "changed");
              p.setNull(2, Types.DECIMAL);
              p.setInt(3, 13);
              p.setInt(4, 14);
            }));
    equal(
        "13;14",
        execute(
            "SELECT id FROM jdbc_params WHERE name = ? ORDER BY id",
            p -> p.setString(1, "changed")));
  }

  private static void delete() throws SQLException {
    try (PreparedStatement p = connection.prepareStatement("DELETE FROM jdbc_params WHERE id = ?")) {
      for (int i = 10; i < 15; i++) {
        p.setInt(1, i);
        equal("1", String.valueOf(p.executeUpdate()));
      }
      equal("0", String.valueOf(p.executeUpdate()));
    }
  }

  private static void unknownTypes() throws SQLException {
    equal("a", execute("SELECT ?", p -> p.setString(1, "a")));
    equal("5", execute("SELECT CAST(? AS INTEGER)", p -> p.setInt(1, 5)));
    String optional = "SELECT id FROM jdbc_params WHERE (? IS NULL OR id = ?) ORDER BY id";
    equal(
        "2",
        execute(
            optional,
            p -> {
              p.setString(1, "2");
              p.setString(2, "2");
            }));
    equal(
        "1;2",
        execute(
            optional,
            p -> {
              p.setNull(1, Types.VARCHAR);
              p.setNull(2, Types.VARCHAR);
            }));
  }

  /** The ways around the driver's limits that the README gives. */
  private static void documentedWorkarounds() throws SQLException {
    equal(
        "12345678901234567.890000000",
        execute(
            "SELECT CAST(CAST(? AS VARCHAR) AS DECIMAL(38,9))::VARCHAR",
            p -> p.setString(1, "12345678901234567.89")));
    // With casts the second parameter is known too, and takes a number.
    equal(
        "2",
        execute(
            "SELECT id FROM jdbc_params"
                + " WHERE (CAST(? AS INTEGER) IS NULL OR id = CAST(? AS INTEGER)) ORDER BY id",
            p -> {
              p.setInt(1, 2);
              p.setInt(2, 2);
            }));
    String[][] texts = {
      {"INTERVAL", "1 day"}, {"INTEGER[]", "[1, 2]"}, {"STRUCT(a INTEGER)", "{'a': 1}"}, {"mood", "ok"}
    };
    execute("DROP TYPE IF EXISTS mood", p -> {});
    execute("CREATE TYPE mood AS ENUM ('ok', 'bad')", p -> {});
    for (String[] text : texts) {
      execute("CREATE OR REPLACE TABLE jdbc_text (x " + text[0] + ")", p -> {});
      equal(
          "1", execute("INSERT INTO jdbc_text VALUES (?)", p -> p.setString(1, text[1])));
      equal(
          text[1],
          execute("SELECT x::VARCHAR FROM jdbc_text WHERE x = ?", p -> p.setString(1, text[1])));
    }
    execute("DROP TABLE jdbc_text", p -> {});
  }

  private static void refused() {
    String insert = "INSERT INTO jdbc_params (%s) VALUES (?)";
    refuses(
        "more than 15 digits",
        String.format(insert, "amount"),
        p -> p.setBigDecimal(1, new BigDecimal("12345678901234567.89")));
    refuses("out of range", String.format(insert, "id"), p -> p.setLong(1, 5_000_000_000L));
    // The driver would send the local time without saying so.
    refuses(
        "not yet supported",
        String.format(insert, "atz"),
        p -> p.setTimestamp(1, Timestamp.valueOf("2024-07-01 12:34:56")));
  }

  // -- helpers ----------------------------------------------------------------------------------

  private static void check(String name, Check check) {
    try {
      check.run();
      System.out.println("ok   " + name);
    } catch (Exception | AssertionError e) {
      failures++;
      System.out.println("FAIL " + name + ": " + e);
    }
  }

  /** Runs a statement once and returns its rows, or the number of rows it changed. */
  private static String execute(String sql, Binder binder) throws SQLException {
    try (PreparedStatement p = connection.prepareStatement(sql)) {
      binder.bind(p);
      return p.execute() ? rows(p.getResultSet()) : String.valueOf(p.getUpdateCount());
    }
  }

  private static String rows(ResultSet result) throws SQLException {
    try (result) {
      StringBuilder rows = new StringBuilder();
      while (result.next()) {
        rows.append(rows.length() == 0 ? "" : ";");
        for (int i = 1; i <= result.getMetaData().getColumnCount(); i++) {
          rows.append(i == 1 ? "" : "|").append(result.getString(i));
        }
      }
      return rows.toString();
    }
  }

  private static void refuses(String message, String sql, Binder binder) {
    try {
      execute(sql, binder);
    } catch (Exception e) {
      for (Throwable t = e; t != null; t = t.getCause()) {
        if (String.valueOf(t.getMessage()).contains(message)) {
          return;
        }
      }
      throw new AssertionError(sql + " failed with another error: " + e);
    }
    throw new AssertionError(sql + " was not refused");
  }

  private static void equal(String want, String got) {
    if (!want.equals(got)) {
      throw new AssertionError("want " + want + ", got " + got);
    }
  }
}
