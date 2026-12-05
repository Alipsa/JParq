package jparq.engine.function;

import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.StringValue;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import se.alipsa.jparq.engine.function.FunctionSupport;

/**
 * Keeps the character-result function list in step with the central dispatch:
 * every name the type classifier trusts must be a function the dispatch
 * actually handles.
 */
class FunctionSupportTest {

  private static final Schema RECORD_SCHEMA = SchemaBuilder.record("test_record").fields().endRecord();

  /**
   * Feeds each listed name to the dispatch with a single string argument and
   * verifies the name is handled, either by returning a value or by failing with
   * an argument-specific error rather than the unsupported-function fallthrough.
   *
   * @param name
   *          the function name from the character-result list
   */
  @ParameterizedTest
  @MethodSource("characterResultFunctionNames")
  void characterResultFunctionsAreDispatched(String name) {
    FunctionSupport support = new FunctionSupport(null, List.of(), Set.of(), Map.of(), null,
        (expression, record) -> FunctionSupportTest.literal(expression));
    Function function = new Function(name);
    function.setParameters(new StringValue("abc"));
    GenericRecord record = new GenericData.Record(RECORD_SCHEMA);
    try {
      support.evaluate(function, record);
    } catch (IllegalArgumentException failure) {
      assertFalse(failure.getMessage().contains("Unsupported function"),
          name + " is listed as a character-result function but is not dispatched");
    }
  }

  /**
   * Supplies the listed names for the dispatch-coverage test.
   *
   * @return one stream element per listed function name
   */
  static Stream<String> characterResultFunctionNames() {
    return FunctionSupport.characterResultFunctionNames().stream().sorted();
  }

  /**
   * Resolves the literal argument forms used by the dispatch-coverage test.
   *
   * @param expression
   *          literal expression
   * @return the literal value
   */
  private static Object literal(Expression expression) {
    if (expression instanceof StringValue value) {
      return value.getValue();
    }
    if (expression instanceof LongValue value) {
      return value.getValue();
    }
    if (expression instanceof NullValue) {
      return null;
    }
    throw new IllegalArgumentException("Unresolved expression: " + expression);
  }
}
