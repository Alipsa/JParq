package se.alipsa.jparq.engine;

import java.util.Locale;
import java.util.Set;
import net.sf.jsqlparser.expression.Alias;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.AllTableColumns;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.ParenthesedFromItem;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.TableFunction;
import net.sf.jsqlparser.statement.select.Values;

/**
 * Rejects SQL reserved words used as unquoted query identifiers before any rows
 * are evaluated, preserving the identifier contract JSqlParser 5.4 enforced in
 * its lexer.
 *
 * <p>
 * ISO/IEC 9075-2 Subclause 5.2 Syntax Rule 26 forbids the case-normal form of a
 * regular identifier from equaling any reserved word of the
 * {@code <reserved word>} production; delimited identifiers are exempt.
 * JSqlParser 5.4.334 accepts several of those words in name positions, so this
 * validation checks identifier definitions in the parsed AST. The checked words
 * are the intersection of the standard production with the keywords JSqlParser
 * 5.4 rejected in at least one identifier position, applied uniformly to every
 * checked position; this also rejects words such as ON that the old lexer
 * accepted in some positions (#415). Type and function designators the old
 * lexer treated as plain identifiers stay usable, and non-reserved dialect
 * keywords the old lexer over-rejected are newly accepted.
 *
 * <p>
 * This is a partial check: it covers those 49 words, not the full 324-word
 * production. Reserved words outside the set — ALL, CASE, BY, and the rest —
 * were already accepted by JSqlParser 5.4 in every checked position, so queries
 * such as {@code FROM mtcars AS all}, {@code SELECT carb AS case}, or
 * {@code WITH by AS (...)} run on both parser builds. Closing that pre-existing
 * gap is tracked in #415.
 */
final class ReservedIdentifierValidation {

  /**
   * Reserved words of ISO/IEC 9075-2 Subclause 5.2 that JSqlParser 5.4 rejected
   * in identifier positions, in lower case.
   */
  private static final Set<String> RESERVED_WORDS = Set.of("and", "as", "between", "both", "check", "constraint",
      "cross", "current", "distinct", "else", "except", "exists", "false", "fetch", "for", "foreign", "from", "full",
      "having", "inner", "intersect", "into", "is", "join", "lateral", "like", "natural", "not", "null", "offset", "on",
      "only", "or", "outer", "recursive", "returns", "select", "set", "tablesample", "trailing", "true", "union",
      "unique", "unknown", "using", "when", "where", "window", "with");

  /** Prevents utility class instantiation. */
  private ReservedIdentifierValidation() {
  }

  /**
   * Validates every identifier definition in the query, including nested query
   * scopes that execution might skip.
   *
   * @param query
   *          parsed statement with original identifier quoting
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when an unquoted identifier is a reserved
   *           word
   */
  static void validate(Select query) {
    visitSelect(query);
  }

  /**
   * Checks the query's own identifier definitions, then descends into CTE bodies,
   * set-operation branches, and values rows.
   *
   * @param query
   *          query to inspect
   */
  private static void visitSelect(Select query) {
    if (query.getWithItemsList() != null) {
      for (var item : query.getWithItemsList()) {
        validateIdentifier(item.getAliasName(), "common table expression name");
        if (item.getWithItemList() != null) {
          for (var column : item.getWithItemList()) {
            if (column.getExpression() instanceof Column columnName) {
              validateIdentifier(columnName.getColumnName(), "common table expression column name");
            }
          }
        }
        visitSelect(item.getSelect());
      }
    }
    if (query instanceof ParenthesedSelect nested) {
      visitSelect(nested.getSelect());
    } else if (query instanceof SetOperationList set) {
      set.getSelects().forEach(ReservedIdentifierValidation::visitSelect);
      if (set.getOrderByElements() != null) {
        set.getOrderByElements().forEach(key -> visitExpression(key.getExpression()));
      }
    } else if (query instanceof Values values) {
      visitExpression(values.getExpressions());
    } else if (query instanceof PlainSelect plain) {
      visitPlainSelect(plain);
    }
  }

  /**
   * Checks the projection, inputs, and clause expressions of a SELECT body.
   *
   * @param query
   *          SELECT body to inspect
   */
  private static void visitPlainSelect(PlainSelect query) {
    visitInput(query.getFromItem());
    if (query.getJoins() != null) {
      for (var join : query.getJoins()) {
        visitInput(join.getFromItem());
        join.getOnExpressions().forEach(ReservedIdentifierValidation::visitExpression);
      }
    }
    if (query.getSelectItems() != null) {
      query.getSelectItems().forEach(item -> {
        validateIdentifier(item.getAliasName(), "output column alias");
        if (!(item.getExpression() instanceof AllTableColumns)) {
          visitExpression(item.getExpression());
        }
      });
    }
    visitExpression(query.getWhere());
    visitExpression(query.getHaving());
    visitExpression(query.getQualify());
    if (query.getGroupBy() != null) {
      visitExpression(query.getGroupBy().getGroupByExpressionList());
      if (query.getGroupBy().getGroupingSets() != null) {
        query.getGroupBy().getGroupingSets().forEach(ReservedIdentifierValidation::visitExpression);
      }
    }
    if (query.getOrderByElements() != null) {
      query.getOrderByElements().forEach(key -> visitExpression(key.getExpression()));
    }
    if (query.getDistinct() != null && query.getDistinct().getOnSelectItems() != null) {
      query.getDistinct().getOnSelectItems().forEach(item -> visitExpression(item.getExpression()));
    }
    if (query.getWindowDefinitions() != null) {
      for (var window : query.getWindowDefinitions()) {
        validateIdentifier(window.getWindowName(), "window name");
        validateIdentifier(window.getBaseWindowName(), "window name");
        window.getAllExpressions().forEach(ReservedIdentifierValidation::visitExpression);
      }
    }
  }

  /**
   * Checks a FROM input: nested queries, grouped inputs with joins, table
   * functions, table names, and every alias the input carries, including its
   * column list.
   *
   * @param input
   *          FROM input, or null for a table-free query
   */
  private static void visitInput(FromItem input) {
    if (input == null) {
      return;
    }
    if (input instanceof ParenthesedSelect nested) {
      visitSelect(nested);
    } else if (input instanceof ParenthesedFromItem group) {
      visitInput(group.getFromItem());
      if (group.getJoins() != null) {
        for (var join : group.getJoins()) {
          visitInput(join.getFromItem());
          join.getOnExpressions().forEach(ReservedIdentifierValidation::visitExpression);
        }
      }
    } else if (input instanceof TableFunction function) {
      visitExpression(function.getFunction());
    }
    Alias alias = input.getAlias();
    if (alias != null) {
      validateIdentifier(alias.getName(), "alias");
      if (alias.getAliasColumns() != null) {
        for (Alias.AliasColumn column : alias.getAliasColumns()) {
          validateIdentifier(column.name, "derived table column name");
        }
      }
    }
    if (input instanceof Table table) {
      validateIdentifier(table.getName(), "table name");
      validateIdentifier(table.getSchemaName(), "schema name");
    }
  }

  /**
   * Visits an expression with nested query scope boundaries, giving each embedded
   * SELECT its own identifier definitions to check.
   *
   * @param expression
   *          expression to inspect, or null
   */
  private static void visitExpression(Expression expression) {
    if (expression == null) {
      return;
    }
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Select nested, S context) {
        visitSelect(nested);
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(ParenthesedSelect nested, S context) {
        return visit((Select) nested, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(AnyComparisonExpression comparison, S context) {
        visitSelect(comparison.getSelect());
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        validateIdentifier(analytic.getWindowName(), "window name");
        return super.visit(analytic, context);
      }
    }, null);
  }

  /**
   * Rejects an unquoted identifier that names a reserved word. Delimited
   * identifiers are exempt because ISO/IEC 9075-2 Subclause 5.2 Syntax Rule 26
   * constrains only regular identifiers.
   *
   * @param raw
   *          identifier text as the parser preserved it, including any quote
   *          characters, or null when the position is unoccupied
   * @param position
   *          human-readable name of the identifier position
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the unquoted identifier is reserved
   */
  private static void validateIdentifier(String raw, String position) {
    if (raw == null || raw.isBlank()) {
      return;
    }
    Identifier identifier = Identifier.of(raw);
    if (identifier == null || identifier.quoted()) {
      return;
    }
    if (RESERVED_WORDS.contains(identifier.text().toLowerCase(Locale.ROOT))) {
      throw SqlExceptions.syntaxFailure("Reserved word '" + raw + "' cannot be used as an unquoted " + position);
    }
  }
}