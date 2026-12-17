package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.ResultSetMetaData;
import java.sql.Types;
import org.junit.jupiter.api.Test;

/**
 * Verifies that MIN and MAX over TINYINT and SMALLINT operands report the
 * argument's narrow declared type and class instead of widening to INTEGER,
 * with and without rows and as window aggregates (#371).
 */
class MinMaxNarrowIntegerTest {

  private static String url() {
    return "jdbc:jparq:" + Path.of("src/test/resources").toAbsolutePath();
  }

  /**
   * A MAX over a SMALLINT cast reports SMALLINT metadata and returns Short
   * values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void maxOverSmallintCastReportsSmallint() throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT MAX(CAST(cyl AS SMALLINT)) FROM mtcars")) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertEquals((short) 8, result.getObject(1));
        assertFalse(result.next());
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
      }
    }
  }

  /**
   * A MIN over a TINYINT cast reports TINYINT metadata and returns Byte values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void minOverTinyintCastReportsTinyint() throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT MIN(CAST(cyl AS TINYINT)) FROM mtcars")) {
        assertDeclaration(result.getMetaData(), Types.TINYINT, "TINYINT", Byte.class);
        assertTrue(result.next());
        assertEquals((byte) 4, result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * An empty MIN over a SMALLINT cast still reports SMALLINT metadata (#320,
   * #371).
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void emptyMinOverSmallintCastReportsSmallint() throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT MIN(CAST(cyl AS SMALLINT)) FROM mtcars WHERE cyl = 99")) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Window MIN and MAX over SMALLINT casts report SMALLINT metadata and return
   * Short values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void windowMinMaxOverSmallintCastReportSmallint() throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("""
          SELECT MIN(CAST(id AS SMALLINT)) OVER () AS lo, MAX(CAST(id AS SMALLINT)) OVER () AS hi
          FROM (VALUES (1), (2)) t(id)
          """)) {
        assertDeclaration(result.getMetaData(), 1, Types.SMALLINT, Short.class);
        assertDeclaration(result.getMetaData(), 2, Types.SMALLINT, Short.class);
        int rows = 0;
        while (result.next()) {
          assertEquals((short) 1, result.getObject(1));
          assertEquals((short) 2, result.getObject(2));
          rows++;
        }
        assertEquals(2, rows);
      }
    }
  }

  /**
   * A grouped MAX over a SMALLINT cast reports SMALLINT metadata in both the
   * grouping key and the aggregate.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void groupedMaxOverSmallintCastReportsSmallint() throws Exception {
    String sql = "SELECT CAST(cyl AS SMALLINT), MAX(CAST(cyl AS SMALLINT)) FROM mtcars GROUP BY cyl ORDER BY cyl";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), 1, Types.SMALLINT, Short.class);
        assertDeclaration(result.getMetaData(), 2, Types.SMALLINT, Short.class);
        assertTrue(result.next());
        assertEquals((short) 4, result.getObject(1));
        assertEquals((short) 4, result.getObject(2));
      }
    }
  }

  /**
   * A derived table over a SMALLINT MAX keeps SMALLINT metadata and Short values
   * when read through the materialized row.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void derivedTableOverSmallintMaximumReportsShortValues() throws Exception {
    String sql = "SELECT x FROM (SELECT MAX(CAST(cyl AS SMALLINT)) AS x FROM mtcars) q";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertEquals((short) 8, result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * A CTE over a TINYINT MIN keeps TINYINT metadata and Byte values when read
   * through the materialized row.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void cteOverTinyintMinimumReportsByteValues() throws Exception {
    String sql = "WITH c AS (SELECT MIN(CAST(cyl AS TINYINT)) AS x FROM mtcars) SELECT x FROM c";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), Types.TINYINT, "TINYINT", Byte.class);
        assertTrue(result.next());
        assertEquals((byte) 4, result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * A plain SMALLINT cast read through a derived table reports SMALLINT metadata
   * and Short values, and a nested MAX over it stays consistent.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void derivedTableOverSmallintCastReportsShortValues() throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT x FROM (SELECT CAST(cyl AS SMALLINT) AS x FROM mtcars) q")) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertEquals((short) 6, result.getObject(1));
      }
      try (
          var result = statement.executeQuery("SELECT MAX(x) FROM (SELECT CAST(cyl AS SMALLINT) AS x FROM mtcars) q")) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertEquals((short) 8, result.getObject(1));
      }
    }
  }

  /**
   * A window MAX over a SMALLINT cast read through a derived table reports
   * SMALLINT metadata and Short values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void derivedTableOverWindowSmallintMaximumReportsShortValues() throws Exception {
    String sql = "SELECT x FROM (SELECT MAX(CAST(cyl AS SMALLINT)) OVER () AS x FROM mtcars) q";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertEquals((short) 8, result.getObject(1));
      }
    }
  }

  /**
   * Window MIN and MAX over CTE narrow integer columns keep the columns' SMALLINT
   * declaration in metadata and Short values, matching the operand's declared
   * type (ISO/IEC 9075-2 10.9 SR 5f).
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void windowAggregatesOverCteNarrowColumnsReportNarrowTypes() throws Exception {
    String sql = "WITH d AS (SELECT CAST(cyl AS SMALLINT) s, CAST(cyl AS TINYINT) t FROM mtcars)"
        + " SELECT MAX(s) OVER () AS max_s, MIN(s) OVER (ORDER BY s) AS min_s FROM d";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), 1, Types.SMALLINT, Short.class);
        assertDeclaration(result.getMetaData(), 2, Types.SMALLINT, Short.class);
        int rows = 0;
        while (result.next()) {
          assertEquals((short) 8, result.getObject(1));
          assertEquals((short) 4, result.getObject(2));
          rows++;
        }
        assertEquals(32, rows);
      }
    }
  }

  /**
   * Navigation windows over CTE narrow integer columns keep TINYINT and SMALLINT
   * metadata and Byte/Short values (ISO/IEC 9075-2 6.10 SR 7j v, 8c).
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void navigationWindowsOverCteNarrowColumnsReportNarrowTypes() throws Exception {
    String sql = "WITH d AS (SELECT CAST(cyl AS SMALLINT) s, CAST(cyl AS TINYINT) t FROM mtcars)"
        + " SELECT LAG(t) OVER (ORDER BY t), LEAD(t) OVER (ORDER BY t), FIRST_VALUE(t) OVER (ORDER BY t),"
        + " LAST_VALUE(s) OVER (ORDER BY s ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),"
        + " NTH_VALUE(s, 1) OVER (ORDER BY s) FROM d ORDER BY t FETCH FIRST 1 ROW ONLY";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        var metadata = result.getMetaData();
        assertDeclaration(metadata, 1, Types.TINYINT, Byte.class);
        assertDeclaration(metadata, 2, Types.TINYINT, Byte.class);
        assertDeclaration(metadata, 3, Types.TINYINT, Byte.class);
        assertDeclaration(metadata, 4, Types.SMALLINT, Short.class);
        assertDeclaration(metadata, 5, Types.SMALLINT, Short.class);
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertEquals((byte) 4, result.getObject(2));
        assertEquals((byte) 4, result.getObject(3));
        assertEquals((short) 8, result.getObject(4));
        assertEquals((short) 4, result.getObject(5));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Scalar subqueries over CTE narrow integer columns keep the aggregate's
   * SMALLINT and TINYINT declarations in both metadata and values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void scalarSubqueriesOverCteNarrowColumnsReportNarrowTypes() throws Exception {
    String sql = "WITH d AS (SELECT CAST(cyl AS SMALLINT) s, CAST(cyl AS TINYINT) t FROM mtcars)"
        + " SELECT (SELECT MAX(s) FROM d), (SELECT MIN(t) FROM d)";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), 1, Types.SMALLINT, Short.class);
        assertDeclaration(result.getMetaData(), 2, Types.TINYINT, Byte.class);
        assertTrue(result.next());
        assertEquals((short) 8, result.getObject(1));
        assertEquals((byte) 4, result.getObject(2));
        assertFalse(result.next());
      }
    }
  }

  /**
   * A scalar subquery and navigation windows over a derived table's narrow column
   * report SMALLINT metadata and Short values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void derivedTableNavigationAndScalarSubqueryReportNarrowTypes() throws Exception {
    String sql = "SELECT (SELECT MAX(s) FROM (SELECT CAST(cyl AS SMALLINT) s FROM mtcars) inner_d),"
        + " MAX(s) OVER (), LAG(s) OVER (ORDER BY s), FIRST_VALUE(s) OVER (ORDER BY s)"
        + " FROM (SELECT CAST(cyl AS SMALLINT) s FROM mtcars) d ORDER BY s FETCH FIRST 1 ROW ONLY";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        var metadata = result.getMetaData();
        for (int column = 1; column <= 4; column++) {
          assertDeclaration(metadata, column, Types.SMALLINT, Short.class);
        }
        assertTrue(result.next());
        assertEquals((short) 8, result.getObject(1));
        assertEquals((short) 8, result.getObject(2));
        assertNull(result.getObject(3));
        assertEquals((short) 4, result.getObject(4));
        assertFalse(result.next());
      }
    }
  }

  /**
   * A grouped MAX read through a derived table with ordering reports SMALLINT
   * metadata and Short values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void derivedTableOverGroupedSmallintMaximumReportsShortValues() throws Exception {
    String sql = "SELECT x FROM (SELECT MAX(CAST(cyl AS SMALLINT)) AS x FROM mtcars GROUP BY gear) q ORDER BY x";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertEquals((short) 6, result.getObject(1));
      }
    }
  }

  /**
   * A TINYINT cast read through a join reports TINYINT metadata and Byte values
   * on both sides of the join.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void joinedDerivedTableOverTinyintCastReportsByteValues() throws Exception {
    String sql = "SELECT t.x FROM (SELECT CAST(cyl AS TINYINT) AS x FROM mtcars) t JOIN mtcars m ON t.x = m.cyl";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), Types.TINYINT, "TINYINT", Byte.class);
        assertTrue(result.next());
        assertEquals((byte) 6, result.getObject(1));
      }
    }
  }

  /**
   * A recursive CTE anchored on a SMALLINT cast reports SMALLINT metadata and
   * Short values for every generated row.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void recursiveCteOverSmallintAnchorReportsShortValues() throws Exception {
    String sql = "WITH RECURSIVE r(n) AS (SELECT CAST(1 AS SMALLINT)"
        + " UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        for (short expected = 1; expected <= 3; expected++) {
          assertTrue(result.next());
          assertEquals(expected, result.getObject(1));
        }
        assertFalse(result.next());
      }
    }
  }

  /**
   * A recursive CTE whose recursion exceeds the SMALLINT range fails with 22003
   * instead of silently wrapping, which could otherwise recurse without end
   * (#371).
   *
   * @throws Exception
   *           if connection creation fails
   */
  @Test
  void recursiveCteOverflowingSmallintRaisesOutOfRange() throws Exception {
    String sql = "WITH RECURSIVE r(n) AS (SELECT CAST(32766 AS SMALLINT)"
        + " UNION ALL SELECT n + 1 FROM r WHERE n < 32769 AND n > 0) SELECT COUNT(*) FROM r";
    assertRecursiveOverflow(sql);
  }

  /**
   * A recursive CTE whose recursion exceeds the TINYINT range fails with 22003
   * instead of silently wrapping (#371).
   *
   * @throws Exception
   *           if connection creation fails
   */
  @Test
  void recursiveCteOverflowingTinyintRaisesOutOfRange() throws Exception {
    String sql = "WITH RECURSIVE r(n) AS (SELECT CAST(126 AS TINYINT)"
        + " UNION ALL SELECT n + 1 FROM r WHERE n < 129 AND n > 0) SELECT COUNT(*) FROM r";
    assertRecursiveOverflow(sql);
  }

  /**
   * A recursive CTE that stores a value outside the SMALLINT range fails with
   * 22003 even when the overflowing column is never read, because the row is
   * rejected when it is stored (#371).
   *
   * @throws Exception
   *           if connection creation fails
   */
  @Test
  void recursiveCteStoringOutOfRangeSmallintRaisesWithoutReading() throws Exception {
    String sql = "WITH RECURSIVE r(n, k) AS (SELECT CAST(32767 AS SMALLINT), 1"
        + " UNION ALL SELECT n + 1, k + 1 FROM r WHERE k < 2) SELECT COUNT(*) FROM r";
    assertRecursiveOverflow(sql);
  }

  /**
   * Asserts that a recursive CTE query exceeding its anchor's narrow integer
   * range fails with a numeric range data exception.
   *
   * @param sql
   *          recursive CTE query whose recursion overflows the anchor type
   * @throws Exception
   *           if connection creation fails
   */
  private static void assertRecursiveOverflow(String sql) throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      var error = assertThrows(java.sql.SQLDataException.class, () -> {
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            result.getObject(1);
          }
        }
      }, sql);
      assertEquals("22003", error.getSQLState(), sql);
    }
  }

  /**
   * A LATERAL derived table over a SMALLINT MAX reports SMALLINT metadata and
   * Short values.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void lateralDerivedTableOverSmallintMaximumReportsShortValues() throws Exception {
    String sql = "SELECT x FROM mtcars CROSS JOIN LATERAL"
        + " (SELECT MAX(CAST(m.cyl AS SMALLINT)) AS x FROM mtcars m) l";
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(sql)) {
        assertDeclaration(result.getMetaData(), Types.SMALLINT, "SMALLINT", Short.class);
        assertTrue(result.next());
        assertEquals((short) 8, result.getObject(1));
      }
    }
  }

  /**
   * Checks the public metadata describing a single aggregate result.
   *
   * @param metadata
   *          result metadata
   * @param type
   *          expected JDBC type
   * @param typeName
   *          expected type name
   * @param valueClass
   *          expected Java value class
   * @throws Exception
   *           if metadata access fails
   */
  private static void assertDeclaration(ResultSetMetaData metadata, int type, String typeName, Class<?> valueClass)
      throws Exception {
    assertDeclaration(metadata, 1, type, valueClass);
    assertEquals(typeName, metadata.getColumnTypeName(1));
  }

  /**
   * Checks the JDBC type and Java class of the given column.
   *
   * @param metadata
   *          result metadata
   * @param column
   *          one-based column index
   * @param type
   *          expected JDBC type
   * @param valueClass
   *          expected Java value class
   * @throws Exception
   *           if metadata access fails
   */
  private static void assertDeclaration(ResultSetMetaData metadata, int column, int type, Class<?> valueClass)
      throws Exception {
    assertEquals(type, metadata.getColumnType(column));
    assertEquals(valueClass.getName(), metadata.getColumnClassName(column));
  }
}
