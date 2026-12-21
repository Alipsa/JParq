package jparq.functions.strfunc;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * SUBSTRING and OVERLAY numeric operands must fail with a classified SQLState.
 */
class SubstringPositionTypeTest {

  private static String jdbcUrl() throws URISyntaxException {
    URL mtcarsUrl = SubstringPositionTypeTest.class.getResource("/mtcars.parquet");
    Path dir = Paths.get(mtcarsUrl.toURI()).getParent();
    return "jdbc:jparq:" + dir.toAbsolutePath();
  }

  private static void assertClassified(String sql) throws Exception {
    List<String> chain = new ArrayList<>();
    try (var connection = DriverManager.getConnection(jdbcUrl()); var statement = connection.createStatement()) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            result.getObject(1);
          }
        }
      });
      Throwable t = failure;
      while (t != null) {
        chain.add(t.getClass().getName() + ": " + t.getMessage() + " ["
            + (t instanceof SQLException s ? s.getSQLState() : "") + "]");
        t = t.getCause();
      }
      assertTrue("42000".equals(failure.getSQLState()) || "22018".equals(failure.getSQLState()),
          "Expected SQLState 42000 or 22018 for " + sql + " but got " + failure.getSQLState() + " chain=" + chain);
    }
  }

  @Test
  void nonNumericSubstringPositionIsClassified() throws Exception {
    assertClassified("SELECT SUBSTRING('abc' FROM LOCALTIME)");
  }

  @Test
  void nonNumericSubstringLengthIsClassified() throws Exception {
    assertClassified("SELECT SUBSTRING('abc' FROM 1 FOR LOCALTIME)");
  }

  @Test
  void nonNumericOverlayPositionIsClassified() throws Exception {
    assertClassified("SELECT OVERLAY('abc' PLACING 'x' FROM LOCALTIME)");
  }
}
