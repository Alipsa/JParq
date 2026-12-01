package jparq.engine;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.SqlParser;

/** Verifies datetime dependency detection throughout parsed query scopes. */
class PreparedQueryAnalysisTest {
  /**
   * Recognizes datetime keywords, function forms, and nested query scopes.
   *
   * @param sql
   *          datetime-dependent query
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT CURRENT_TIMESTAMP", "SELECT CURRENT_TIME", "SELECT CURRENT_DATE", "SELECT LOCALTIME",
      "SELECT LOCALTIMESTAMP", "SELECT CURRENT_DATE()", "SELECT {fn CURTIME()}", "SELECT {fn NOW()}",
      "WITH c AS (SELECT CURRENT_TIMESTAMP AS ts) SELECT ts FROM c", "SELECT * FROM (SELECT LOCALTIMESTAMP AS ts) t",
      "SELECT 1 UNION ALL SELECT EXTRACT(HOUR FROM LOCALTIME)", "SELECT (SELECT CURRENT_TIMESTAMP)",
      "SELECT * FROM (VALUES (CURRENT_DATE)) t(d)", "SELECT * FROM UNNEST(ARRAY[CURRENT_TIME]) t(v)",
      "SELECT 1 FROM mtcars WHERE EXISTS (SELECT 1 WHERE CURRENT_TIME = CURRENT_TIME)",
      "SELECT ROW_NUMBER() OVER (ORDER BY CURRENT_TIMESTAMP) FROM mtcars",
      "SELECT TIMESTAMPADD(DAY, 1, TIME '10:00:00')", "SELECT TIMESTAMPADD(QUARTER, 1, TIME '10:00:00')",
      "SELECT TIMESTAMPDIFF(DAY, TIME '10:00:00', DATE '2024-01-01')", "SELECT TIMESTAMPADD(DAY, 1, {t '10:00:00'})",
      "SELECT TIMESTAMPADD(DAY, 1, CAST('10:00:00' AS TIME))",
      "SELECT TIMESTAMPDIFF(DAY, CAST('10:00:00' AS TIME), DATE '2024-01-01')",
      "SELECT TIMESTAMPADD(SQL_TSI_DAY, 1, TIMESTAMPADD(SQL_TSI_HOUR, 1, TIME '10:00:00'))",
      "SELECT TIMESTAMPADD(DAY, 1, CAST('10:00:00' AS TIME(2)))", "SELECT TIMESTAMPADD(DAY, 1, disp) FROM mtcars"
  })
  void detectsDatetimeDependency(String sql) {
    assertTrue(SqlParser.prepareQuery(sql).timeDependent(), sql);
  }

  /**
   * Quoted identifiers, strings, and comments do not create datetime
   * dependencies.
   *
   * @param sql
   *          query without datetime value functions
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT 'CURRENT_TIMESTAMP'", "SELECT 1 AS \"CURRENT_DATE\"", "SELECT \"LOCALTIME\" FROM mtcars",
      "SELECT m.\"CURRENT_TIMESTAMP\" FROM mtcars m", "SELECT 1 /* CURRENT_TIME */",
      "WITH c AS (SELECT RAND() AS v) SELECT v FROM c", "SELECT 1 -- LOCALTIMESTAMP",
      "SELECT TIMESTAMPADD(HOUR, 1, TIME '10:00:00')",
      "SELECT TIMESTAMPDIFF(HOUR, TIME '10:00:00', TIMESTAMP '2024-01-01 12:00:00')",
      "SELECT TIMESTAMPADD(DAY, 1, DATE '2024-01-01')",
      "SELECT TIMESTAMPDIFF(DAY, DATE '2024-01-01', TIMESTAMP '2024-01-03 06:00:00')",
      "SELECT TIMESTAMPADD(DAY, 1, {d '2024-01-01'})", "SELECT TIMESTAMPADD(DAY, 1, {ts '2024-01-01 00:00:00'})",
      "SELECT TIMESTAMPADD(DAY, 1, CAST('2024-01-01' AS DATE))",
      "SELECT TIMESTAMPDIFF(DAY, CAST('2024-01-01 00:00:00' AS TIMESTAMP), DATE '2024-01-01')",
      "SELECT TIMESTAMPADD(DAY, 1, CAST('2024-01-01 00:00:00' AS TIMESTAMP(3)))",
      "SELECT TIMESTAMPADD(DAY, 1, CAST('2024-01-01 00:00:00' AS DATETIME(6)))",
      "SELECT TIMESTAMPADD(DAY, 1, CAST('2024-01-01 10:00:00+01:00' AS TIMESTAMP WITH TIME ZONE))"
  })
  void ignoresDatetimeTextAndIdentifiers(String sql) {
    assertFalse(SqlParser.prepareQuery(sql).timeDependent(), sql);
  }
}
