package jparq.functions.strfunc;

import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import se.alipsa.jparq.JParqSql;

/** Utility factory for creating {@link JParqSql} instances in tests. */
final class StringFunctionTestSupport {

  private StringFunctionTestSupport() {
  }

  /**
   * Creates a {@link JParqSql} over the mtcars test dataset.
   *
   * @return a new SQL facade for the dataset directory
   */
  static JParqSql createSql() {
    return new JParqSql(jdbcUrl());
  }

  /**
   * Returns the JDBC URL of the directory holding the mtcars test dataset, for
   * tests that need a plain {@link java.sql.Connection} because they assert the
   * SQLState of a failed query, which {@link JParqSql} wraps in a
   * RuntimeException.
   *
   * @return the jdbc:jparq URL of the dataset directory
   */
  static String jdbcUrl() {
    try {
      URL mtcarsUrl = StringFunctionTestSupport.class.getResource("/mtcars.parquet");
      if (mtcarsUrl == null) {
        throw new IllegalStateException("mtcars.parquet must be on the test classpath");
      }
      Path mtcarsPath = Paths.get(mtcarsUrl.toURI());
      return "jdbc:jparq:" + mtcarsPath.getParent().toAbsolutePath();
    } catch (URISyntaxException e) {
      throw new IllegalStateException("Failed to locate mtcars dataset", e);
    }
  }
}
