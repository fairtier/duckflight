import java.math.BigDecimal;
import java.math.BigInteger;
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
import java.util.Random;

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
    check("long decimals next to a parameter", JdbcParameters::longDecimals);
    check("random long decimals", JdbcParameters::randomDecimals);
    check("UPDATE", JdbcParameters::update);
    check("DELETE", JdbcParameters::delete);
    check("parameters of unknown type", JdbcParameters::unknownTypes);
    check("documented forms for decimals", JdbcParameters::decimalForms);
    check("documented forms for other types", JdbcParameters::otherForms);
    check("values that the driver changes", JdbcParameters::changedByDriver);
    check("what is refused", JdbcParameters::refused);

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
              p.setBigDecimal(4, new BigDecimal("12.50"));
              p.setBigDecimal(5, new BigDecimal("124567900.123457001"));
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
        "1|1152921504606846976|it's český?|12.50|124567900.123457001|1.25|2024-02-29"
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
    equal("1", execute(where + "price = ?", p -> p.setBigDecimal(1, new BigDecimal("12.50"))));
    equal(
        "1",
        execute(
            where + "amount = ?",
            p -> p.setBigDecimal(1, new BigDecimal("124567900.123457001"))));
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
    equal("1", execute("SELECT id FROM jdbc_params WHERE total = ?", p -> p.setLong(1, 99)));
    equal("1", execute("SELECT id FROM jdbc_params WHERE ratio > ?", p -> p.setInt(1, 1)));
    // Too large for the INTEGER column: it must not be cut to 32 bits.
    equal(
        "7",
        execute("SELECT count(*) FROM jdbc_params WHERE id < ?", p -> p.setLong(1, 5_000_000_000L)));
  }

  /**
   * DuckDB computes a whole expression as DOUBLE if one value in it is a DOUBLE. These two rows
   * differ only beyond what a DOUBLE holds, so any such expression changes or mixes them up.
   */
  private static void longDecimals() throws SQLException {
    String rows = "124567900.123457001|9007199254740993;124567900.123456992|9007199254740992";
    Binder zero = p -> p.setBigDecimal(1, new BigDecimal("0.000000000"));
    for (String expression :
        new String[] {
          "COALESCE(%s, ?)",
          "CASE WHEN h > 0 THEN %s ELSE ? END",
          "IF(h > 0, %s, ?)",
          "GREATEST(%s, ?)"
        }) {
      resetLong();
      equal("2", execute("UPDATE jdbc_long SET d = " + String.format(expression, "d"), zero));
      equal(
          "2",
          execute(
              "UPDATE jdbc_long SET h = " + String.format(expression, "h"), p -> p.setInt(1, 0)));
      equal(rows, execute("SELECT d::VARCHAR, h::VARCHAR FROM jdbc_long ORDER BY h DESC", p -> {}));
    }
    equal(
        "249135800.246913993",
        execute("SELECT SUM(COALESCE(d, ?))::VARCHAR FROM jdbc_long", zero));
    equal(
        "18014398509481985",
        execute("SELECT SUM(COALESCE(h, ?))::VARCHAR FROM jdbc_long", p -> p.setInt(1, 0)));
    BigDecimal first = new BigDecimal("124567900.123457001");
    for (String condition : new String[] {"d BETWEEN ? AND ?", "d IN (?, ?)"}) {
      equal(
          "9007199254740993",
          execute(
              "SELECT h::VARCHAR FROM jdbc_long WHERE " + condition,
              p -> {
                p.setBigDecimal(1, first);
                p.setBigDecimal(2, first);
              }));
    }
  }

  /** Fills jdbc_long with two rows that are the same as DOUBLE. */
  private static void resetLong() throws SQLException {
    execute("CREATE OR REPLACE TABLE jdbc_long (d DECIMAL(38,9), h HUGEINT)", p -> {});
    execute(
        "INSERT INTO jdbc_long VALUES (124567900.123457001, 9007199254740993),"
            + " (124567900.123456992, 9007199254740992)",
        p -> {});
  }

  private static void randomDecimals() throws SQLException {
    execute("CREATE OR REPLACE TABLE jdbc_random (i INTEGER, d DECIMAL(38,9))", p -> {});
    Random random = new Random(74);
    BigDecimal[] values = new BigDecimal[500];
    try (PreparedStatement insert =
        connection.prepareStatement("INSERT INTO jdbc_random VALUES (?, ?)")) {
      for (int i = 0; i < values.length; i++) {
        int digits = 16 + random.nextInt(6);
        StringBuilder number = new StringBuilder().append(1 + random.nextInt(9));
        while (number.length() < digits) {
          number.append(random.nextInt(10));
        }
        values[i] = new BigDecimal(new BigInteger(number.toString()), 9);
        insert.setInt(1, i);
        insert.setBigDecimal(2, values[i]);
        insert.executeUpdate();
      }
    }
    // Every other value is looked up with the form for text.
    try (PreparedStatement decimal =
            connection.prepareStatement("SELECT i, d::VARCHAR FROM jdbc_random WHERE d = ?");
        PreparedStatement text =
            connection.prepareStatement(
                "SELECT i, d::VARCHAR FROM jdbc_random"
                    + " WHERE d = CAST(CAST(? AS VARCHAR) AS DECIMAL(38,9))")) {
      for (int i = 0; i < values.length; i++) {
        String value = values[i].toPlainString();
        PreparedStatement select = i % 2 == 0 ? decimal : text;
        if (i % 2 == 0) {
          select.setBigDecimal(1, values[i]);
        } else {
          select.setString(1, value);
        }
        equal(i + "|" + value, rows(select.executeQuery()));
      }
    }
    // A double of up to 15 digits is exactly the decimal that it was written as.
    try (PreparedStatement p =
        connection.prepareStatement("SELECT (" + TEXT_FORM + ")::VARCHAR")) {
      for (int i = 0; i < 200; i++) {
        BigDecimal value = BigDecimal.valueOf(random.nextLong(1_000_000_000_000_000L), 9);
        p.setString(1, BigDecimal.valueOf(value.doubleValue()).toPlainString());
        equal(value.toPlainString(), rows(p.executeQuery()));
      }
    }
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

  // The forms that the README gives for a DECIMAL parameter, by the setter they take.
  private static final String INTEGER_FORM = "(CAST(? AS BIGINT) + 0)";
  private static final String TEXT_FORM = "CAST(CAST(? AS VARCHAR) AS DECIMAL(38,9))";

  private static void decimalForms() throws SQLException {
    // The same statement, with the number converted in Java.
    String price = "SELECT id FROM jdbc_params WHERE price > ?";
    equal("1", execute(price, p -> p.setBigDecimal(1, BigDecimal.valueOf(12).setScale(2))));
    equal("", execute(price, p -> p.setBigDecimal(1, BigDecimal.valueOf(12.5).setScale(2))));

    // Compared with a column, and with more decimals than the column has.
    price = "SELECT id FROM jdbc_params WHERE price > ";
    equal("1", execute(price + INTEGER_FORM, p -> p.setInt(1, 12)));
    equal("", execute(price + INTEGER_FORM, p -> p.setLong(1, 13)));
    equal("1", execute(price + TEXT_FORM, p -> p.setString(1, "12.499")));
    equal("", execute(price + TEXT_FORM, p -> p.setString(1, "12.501")));
    // Rounded to the two decimals of the column, this one would be equal.
    equal("", execute(price.replace(">", "=") + TEXT_FORM, p -> p.setString(1, "12.499")));

    // Next to a column with more digits than a DOUBLE holds, in each place a value can have.
    String[][] forms = {
      {INTEGER_FORM, "5", "5.000000000", "124567905.123457001"},
      {INTEGER_FORM, "9007199254740993", "9007199254740993.000000000", "9007199379308893.123457001"},
      {TEXT_FORM, "0.000000001", "0.000000001", "124567900.123457002"},
      {TEXT_FORM, "12345678901234567.89", "12345678901234567.890000000", "12345679025802468.013457001"},
    };
    for (String[] form : forms) {
      Binder binder =
          p -> {
            if (form[0].equals(INTEGER_FORM)) {
              p.setLong(1, Long.parseLong(form[1]));
            } else {
              p.setString(1, new BigDecimal(form[1]).toPlainString());
            }
          };
      String select = "SELECT d::VARCHAR FROM jdbc_long WHERE h = 9007199254740993";
      resetLong();
      equal("2", execute("UPDATE jdbc_long SET d = COALESCE(d, " + form[0] + ")", binder));
      equal("124567900.123457001", execute(select, p -> {}));
      equal("2", execute("UPDATE jdbc_long SET d = d + " + form[0], binder));
      equal(form[3], execute(select, p -> {}));
      equal("2", execute("UPDATE jdbc_long SET d = COALESCE(NULL, " + form[0] + ")", binder));
      equal(form[2], execute(select, p -> {}));
      execute("DELETE FROM jdbc_long", p -> {});
      equal("1", execute("INSERT INTO jdbc_long (d) VALUES (" + form[0] + ")", binder));
      equal(form[2], execute("SELECT d::VARCHAR FROM jdbc_long", p -> {}));
      equal(form[2], execute("SELECT d::VARCHAR FROM jdbc_long WHERE d = " + form[0], binder));
    }

    // A double, as text. DuckDB doesn't round every number with an exponent correctly, so it must
    // not get one.
    String text = "SELECT " + TEXT_FORM + "::VARCHAR";
    Object[][] doubles = {
      {6E-13, "0.000000000"},
      {0.1 + 0.2 - 0.3, "0.000000000"},
      {1E-7, "0.000000100"},
      {1E22, "10000000000000000000000.000000000"},
      {-12.499, "-12.499000000"},
      {-6E-13, "0.000000000"},
    };
    for (Object[] number : doubles) {
      BigDecimal value = BigDecimal.valueOf((double) number[0]);
      equal((String) number[1], execute(text, p -> p.setString(1, value.toPlainString())));
    }

    // What the README warns about. If one of these changes, so must the README. DuckDB 1.5 turned
    // toString()'s 6.0E-13 into 0.000000001; 2.0 rounds it right, but an exponent is still not
    // exact.
    equal(
        "0.000000000",
        execute(text, p -> p.setString(1, BigDecimal.valueOf(6E-13).toString())));
    equal("1.000000000", execute(text, p -> p.setString(1, "9.99999999949E-1")));
    String optional = "SELECT id FROM jdbc_params WHERE (? IS NULL OR price = %s)";
    Binder close =
        p -> {
          p.setString(1, "12.501");
          p.setString(2, "12.501");
        };
    equal("1", execute(String.format(optional, "?"), close));
    equal("", execute(String.format(optional, TEXT_FORM), close));
    equal("DOUBLE", execute("SELECT typeof(1.5 / " + INTEGER_FORM + ")", p -> p.setInt(1, 2)));
    resetLong();
    execute("INSERT INTO jdbc_long (d) VALUES (9792194813.544539929), (9792194813.5445399)", p -> {});
    equal(
        "2",
        execute(
            "SELECT count(*) FROM jdbc_long WHERE d = CAST(? AS DOUBLE)",
            p -> p.setDouble(1, 9792194813.544539929)));
    resetLong();
    execute("UPDATE jdbc_long SET d = COALESCE(d, CAST(? AS DOUBLE))", p -> p.setDouble(1, 0));
    equal(
        "124567900.123456992;124567900.123456992",
        execute("SELECT d::VARCHAR FROM jdbc_long", p -> {}));
    equal(
        "DOUBLE", execute("SELECT typeof(d + ?) FROM jdbc_long LIMIT 1", p -> p.setString(1, "0")));
    equal(
        "DECIMAL(38,3)",
        execute(
            "SELECT typeof(COALESCE(d, CAST(? AS DECIMAL(38,3)))) FROM jdbc_long LIMIT 1",
            p -> p.setBigDecimal(1, new BigDecimal("0.000"))));
    equal(
        "0.123456789",
        execute(
            "SELECT COALESCE(0.123456789012345678::DECIMAL(38,18), " + TEXT_FORM + ")::VARCHAR",
            p -> p.setString(1, "0")));
    equal(
        "0.123456790",
        execute("SELECT " + TEXT_FORM + "::VARCHAR", p -> p.setString(1, "0.1234567899")));
  }

  private static void otherForms() throws SQLException {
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
    equal(
        "0",
        execute(
            "UPDATE jdbc_params SET big = big + ? WHERE id = ?",
            p -> {
              p.setString(1, "1");
              p.setInt(2, 999);
            }));
    equal(
        "1152921504606846977",
        execute(
            "SELECT big + CAST(? AS BIGINT) FROM jdbc_params WHERE id = 1", p -> p.setInt(1, 1)));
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

  /**
   * The README's section about values that arrive changed: first what the driver does, then the
   * safe form. If the first half of one fails, the driver got better, and the README can too.
   */
  private static void changedByDriver() throws SQLException {
    execute(
        "CREATE OR REPLACE TABLE jdbc_driver (i INTEGER, h HUGEINT, ub UBIGINT, ts TIMESTAMP)",
        p -> {});
    equal("1.7 -> 1", driver("i", "?", p -> p.setDouble(1, 1.7), "1.7"));
    execute("UPDATE jdbc_driver SET i = 2", p -> {});
    equal(
        "2",
        execute("SELECT i FROM jdbc_driver WHERE i > " + TEXT_FORM, p -> p.setString(1, "1.7")));
    equal("", execute("SELECT i FROM jdbc_driver WHERE i = " + TEXT_FORM, p -> p.setString(1, "1.7")));

    equal("NaN -> 0", driver("i", "?", p -> p.setDouble(1, Double.NaN), "NaN"));

    String large = "18446744073709551621"; // 2^64 + 5
    equal(large + " -> 5", driver("h", "?", p -> p.setBigDecimal(1, new BigDecimal(large)), large));
    equal(
        large + " -> " + large,
        driver("h", "CAST(CAST(? AS VARCHAR) AS HUGEINT)", p -> p.setString(1, large), large));
    String unsigned = "9223372036854775808"; // 2^63
    equal(
        unsigned + " -> " + unsigned,
        driver("ub", "CAST(CAST(? AS VARCHAR) AS UBIGINT)", p -> p.setString(1, unsigned), unsigned));

    equal("7 -> null", driver("i", "?", p -> p.setObject(1, 7, Types.INTEGER, 0), "7"));
    equal("7 -> null", driver("i", "?", p -> {}, "7"));
    equal("7 -> 7", driver("i", "?", p -> p.setObject(1, 7, Types.INTEGER), "7"));
    equal("7 -> 7", driver("i", "?", p -> p.setObject(1, 7), "7"));

    String time = "2024-07-01 12:34:56.123456";
    equal(
        time + " -> 2024-07-01 12:34:56.123",
        driver("ts", "?", p -> p.setTimestamp(1, Timestamp.valueOf(time)), time));
    equal(
        time + " -> " + time,
        driver("ts", "CAST(CAST(? AS VARCHAR) AS TIMESTAMP)", p -> p.setString(1, time), time));
  }

  /** Stores one value in a column of jdbc_driver and returns "sent -> stored". */
  private static String driver(String column, String form, Binder binder, String sent)
      throws SQLException {
    execute("DELETE FROM jdbc_driver", p -> {});
    equal("1", execute("INSERT INTO jdbc_driver (" + column + ") VALUES (" + form + ")", binder));
    return sent + " -> " + execute("SELECT " + column + "::VARCHAR FROM jdbc_driver", p -> {});
  }

  /** Refusals, most of them by the driver, with the messages that the README quotes. */
  private static void refused() {
    String insert = "INSERT INTO jdbc_params (%s) VALUES (?)";
    String price = String.format(insert, "price");
    refuses(
        "Binding value of type INTEGER is not yet supported for expected Arrow type Decimal(10, 2, 128)",
        price,
        p -> p.setInt(1, 12));
    refuses("Binding value of type LONG is not yet supported", price, p -> p.setLong(1, 12));
    refuses("Binding value of type DOUBLE is not yet supported", price, p -> p.setDouble(1, 12.5));
    refuses("Binding value of type STRING is not yet supported", price, p -> p.setString(1, "12.50"));
    refuses(
        "BigDecimal scale must equal that in the Arrow vector: 1 != 2",
        price,
        p -> p.setBigDecimal(1, new BigDecimal("12.5")));
    refuses(
        "BigDecimal scale must equal that in the Arrow vector: 3 != 2",
        "SELECT id FROM jdbc_params WHERE price > ?",
        p -> p.setBigDecimal(1, new BigDecimal("12.499")));
    refuses(
        "BigDecimal precision cannot be greater than that in the Arrow vector: 11 > 10",
        "SELECT id FROM jdbc_params WHERE price < ?",
        p -> p.setBigDecimal(1, new BigDecimal("123456789.00")));
    refuses(
        "Binding value of type NUMBER is not yet supported for expected Arrow type Utf8",
        "SELECT price + ? FROM jdbc_params",
        p -> p.setBigDecimal(1, new BigDecimal("1.00")));
    // Why HUGEINT is described as an integer: as DECIMAL(38,0), it would take no setLong.
    refuses(
        "Binding value of type LONG is not yet supported",
        "SELECT CAST(? AS DECIMAL(38,0))",
        p -> p.setLong(1, 1));
    // A cast next to a DECIMAL that looks right and is not: DuckDB doesn't know its type. (The bare
    // CAST(? AS BIGINT) used to be the other one; DuckDB 2.0 knows it.)
    refuses(
        "for expected Arrow type Utf8",
        "UPDATE jdbc_params SET amount = amount + ?",
        p -> p.setInt(1, 12));

    refuses("out of range", String.format(insert, "id"), p -> p.setLong(1, 5_000_000_000L));
    refuses("UBIGINT", "INSERT INTO jdbc_driver (ub) VALUES (?)", p -> p.setLong(1, -1));
    refuses(
        "UBIGINT",
        "INSERT INTO jdbc_driver (ub) VALUES (?)",
        p -> p.setBigDecimal(1, new BigDecimal("9223372036854775808")));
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
