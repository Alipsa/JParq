package jparq.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Types;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.ArrayExpressionSchemas;
import se.alipsa.jparq.helper.JdbcTypeMapper;

/**
 * Verifies that string function declarations follow a binary first argument.
 */
class StringFunctionSchemasTest {

  private static final Schema BINARY = Schema.create(Schema.Type.BYTES);
  private static final Schema STRING = Schema.create(Schema.Type.STRING);

  /**
   * Resolves the declared schema of a function call on a column.
   *
   * @param sql
   *          the function call on a single referenced column
   * @param argumentSchema
   *          the referenced column's declaration
   * @return the resolved declaration
   */
  private static Schema resolve(String sql, Schema argumentSchema) {
    Expression expression;
    try {
      expression = CCJSqlParserUtil.parseExpression(sql);
    } catch (Exception failure) {
      throw new AssertionError(failure);
    }
    return ArrayExpressionSchemas.resolve(expression, column -> argumentSchema, select -> null);
  }

  /**
   * A standard binary variant retains a binary first argument's declaration.
   *
   * @param sql
   *          the function call on column {@code b}
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SUBSTRING(b, 1, 2)", "SUBSTRING(b FROM 1 FOR 2)", "LEFT(b, 2)", "RIGHT(b, 2)", "OVERLAY(b PLACING 'x' FROM 1)",
      "TRIM(TRAILING 'x' FROM b)", "TRIM(b)"
  })
  void binaryFirstArgumentYieldsBinaryResult(String sql) {
    assertEquals(Types.BINARY, JdbcTypeMapper.mapSchemaToJdbcType(resolve(sql, BINARY)));
  }

  /**
   * A character first argument keeps the character declaration.
   *
   * @param sql
   *          the function call on column {@code s}
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SUBSTRING(s, 1, 2)", "SUBSTRING(s FROM 1 FOR 2)", "LEFT(s, 2)", "RIGHT(s, 2)", "OVERLAY(s PLACING 'x' FROM 1)",
      "TRIM(TRAILING 'x' FROM s)", "TRIM(s)"
  })
  void characterFirstArgumentYieldsCharacterResult(String sql) {
    assertEquals(Types.VARCHAR, JdbcTypeMapper.mapSchemaToJdbcType(resolve(sql, STRING)));
  }

  /**
   * Functions without a standard binary variant always yield a character
   * declaration, even for a binary first argument.
   */
  @Test
  void nonBinaryVariantFunctionsStayCharacter() {
    assertEquals(Types.VARCHAR, JdbcTypeMapper.mapSchemaToJdbcType(resolve("UPPER(b)", BINARY)));
    assertEquals(Types.VARCHAR, JdbcTypeMapper.mapSchemaToJdbcType(resolve("CONCAT(b, 'x')", BINARY)));
  }
}
