package se.alipsa.jparq.engine;

import java.util.ArrayList;
import java.util.List;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.NullValue;

/**
 * Collects result expressions without evaluating their values or conditions.
 */
public final class ExpressionBranches {
  /** Prevents utility class construction. */
  private ExpressionBranches() {
  }

  /**
   * Identifies a COALESCE expression or its two-argument IFNULL equivalent,
   * independently of name capitalization. In SQL, IFNULL(x, y) selects the first
   * non-NULL argument exactly like COALESCE(x, y).
   *
   * @param expression
   *          expression to inspect
   * @return whether the expression invokes COALESCE or two-argument IFNULL
   */
  public static boolean isCoalesce(Expression expression) {
    if (!(expression instanceof Function function)) {
      return false;
    }
    if ("COALESCE".equalsIgnoreCase(function.getName())) {
      return true;
    }
    return "IFNULL".equalsIgnoreCase(function.getName()) && function.getParameters() != null
        && function.getParameters().size() == 2;
  }

  /**
   * Collects the arguments that determine a conditional function's result type.
   * COALESCE and two-argument IFNULL select among all arguments, whereas
   * NULLIF(V1, V2) yields either NULL or V1 (ISO/IEC 9075-2:2011 §6.12 SR c–d).
   * An untyped NULL literal as V1 falls back to V2 for type inference.
   *
   * @param function
   *          function call to inspect
   * @return result branch expressions, or null when not a conditional function
   */
  public static List<? extends Expression> resultBranches(Function function) {
    if (function == null || function.getName() == null || function.getParameters() == null
        || function.getParameters().isEmpty()) {
      return null;
    }
    if ("NULLIF".equalsIgnoreCase(function.getName())) {
      Expression first = ExpressionEvaluator.unwrapParenthesis(function.getParameters().getFirst());
      return first instanceof NullValue && function.getParameters().size() > 1
          ? function.getParameters()
          : List.of(first);
    }
    return isCoalesce(function) ? function.getParameters() : null;
  }

  /**
   * Collects THEN expressions and an explicit ELSE in SQL order.
   *
   * @param choice
   *          simple or searched CASE expression
   * @return result branches, excluding an omitted ELSE
   */
  public static List<Expression> caseResults(CaseExpression choice) {
    List<Expression> branches = new ArrayList<>();
    if (choice.getWhenClauses() != null) {
      choice.getWhenClauses().forEach(clause -> branches.add(clause.getThenExpression()));
    }
    if (choice.getElseExpression() != null) {
      branches.add(choice.getElseExpression());
    }
    return branches;
  }
}
