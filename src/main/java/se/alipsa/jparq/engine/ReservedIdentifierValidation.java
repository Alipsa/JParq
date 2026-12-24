package se.alipsa.jparq.engine;

import java.util.List;
import java.util.Locale;
import java.util.Set;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.Select;

/**
 * Rejects SQL reserved words used as unquoted query identifiers before any rows
 * are evaluated, preserving the identifier contract JSqlParser 5.4 enforced in
 * its lexer.
 *
 * <p>
 * ISO/IEC 9075-2 Subclause 5.2 Syntax Rule 26 forbids the case-normal form of a
 * regular identifier from equaling any reserved word of the
 * {@code <reserved word>} production; delimited identifiers are exempt. The
 * rule applies to every regular identifier, not only to definitions: column
 * references, their table qualifiers, and join USING columns are checked as
 * well as CTE names, table names, and aliases. JSqlParser 5.4.334 accepts
 * several of those words in name positions, so this validation checks the
 * identifier positions in the parsed AST. The checked words are the
 * intersection of the standard production with the keywords JSqlParser 5.4
 * rejected in at least one identifier position, applied uniformly to every
 * checked position; this also rejects words such as ON that the old lexer
 * accepted in some positions (#415). Type and function designators the old
 * lexer treated as plain identifiers stay usable, and non-reserved dialect
 * keywords the old lexer over-rejected are newly accepted. Boolean and null
 * literals are not column references, so {@code SELECT TRUE} and
 * {@code SELECT NULL} stay unaffected.
 *
 * <p>
 * This is a partial check: it covers those 49 words, not the full 324-word
 * production. Reserved words outside the set — ALL, CASE, BY, and the rest —
 * were already accepted by JSqlParser 5.4 in every checked position, so queries
 * such as {@code FROM mtcars AS all}, {@code SELECT carb AS case}, or
 * {@code WITH by AS (...)} run on both parser builds. Closing that pre-existing
 * gap is tracked in #415.
 */
final class ReservedIdentifierValidation extends QueryScopeWalker {

  /**
   * Reserved words of ISO/IEC 9075-2 Subclause 5.2 that JSqlParser 5.4 rejected
   * in identifier positions, in lower case.
   */
  private static final Set<String> RESERVED_WORDS = Set.of("and", "as", "between", "both", "check", "constraint",
      "cross", "current", "distinct", "else", "except", "exists", "false", "fetch", "for", "foreign", "from", "full",
      "having", "inner", "intersect", "into", "is", "join", "lateral", "like", "natural", "not", "null", "offset", "on",
      "only", "or", "outer", "recursive", "returns", "select", "set", "tablesample", "trailing", "true", "union",
      "unique", "unknown", "using", "when", "where", "window", "with");

  /** Prevents instantiation outside the validate entry point. */
  private ReservedIdentifierValidation() {
  }

  /**
   * Validates every identifier in the query, including nested query scopes that
   * execution might skip.
   *
   * @param query
   *          parsed statement with original identifier quoting
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when an unquoted identifier is a reserved
   *           word
   */
  static void validate(Select query) {
    new ReservedIdentifierValidation().walk(query);
  }

  /** {@inheritDoc} */
  @Override
  protected void checkDefinition(String raw, String position) {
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

  /** {@inheritDoc} */
  @Override
  protected void checkColumnReference(Column column) {
    checkDefinition(column.getColumnName(), "column name");
    Table table = column.getTable();
    if (table != null) {
      List<String> parts = table.getNameParts();
      if (parts != null && !parts.isEmpty()) {
        for (String part : parts) {
          checkDefinition(part, "column qualifier");
        }
      } else {
        checkDefinition(table.getName(), "column qualifier");
        checkDefinition(table.getSchemaName(), "column qualifier");
      }
    }
  }
}
