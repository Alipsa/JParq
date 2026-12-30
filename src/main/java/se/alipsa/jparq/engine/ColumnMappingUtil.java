package se.alipsa.jparq.engine;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.avro.Schema;
import se.alipsa.jparq.helper.JParqUtil;

/**
 * Utility methods for handling qualifier-aware column mappings when resolving
 * canonical field names in multi-table queries.
 */
public final class ColumnMappingUtil {

  private ColumnMappingUtil() {
  }

  /**
   * Builds the unqualified mapping from SQL lookup keys to field names for a
   * schema.
   *
   * @param schema
   *          schema exposing SQL labels and lookup keys, or null
   * @return immutable unqualified column mapping, empty when no schema is
   *         available
   */
  public static Map<String, String> unqualifiedColumnMapping(Schema schema) {
    Map<String, String> columnMap = MaterializedNames.lookupIndex(schema);
    return columnMap.isEmpty() ? Map.of() : Map.copyOf(columnMap);
  }

  /**
   * Builds the qualifier-scoped column mapping for an already-built unqualified
   * mapping, falling back to an empty mapping when no qualifier is present or the
   * schema exposes no columns.
   *
   * @param unqualified
   *          unqualified column mapping of the schema
   * @param qualifier
   *          optional table name or alias scoping the mapping
   * @return immutable mapping from the normalized qualifier to the unqualified
   *         column mapping
   */
  public static Map<String, Map<String, String>> qualifierColumnMapping(Map<String, String> unqualified,
      String qualifier) {
    String normalizedQualifier = JParqUtil.normalizeQualifier(qualifier);
    if (normalizedQualifier != null && !unqualified.isEmpty()) {
      return Map.of(normalizedQualifier, unqualified);
    }
    return Map.of();
  }

  /**
   * Collects physical names and projection aliases eligible for outer fallback.
   * Inner schemas must still be checked before substituting any candidate.
   *
   * @param fieldIndex
   *          normalized names of physical fields
   * @param unqualified
   *          unqualified outer column mappings
   * @param qualified
   *          qualifier mappings, including projection aliases
   * @return normalized candidate column names
   */
  public static Set<String> correlationColumns(Map<String, String> fieldIndex, Map<String, String> unqualified,
      Map<String, Map<String, String>> qualified) {
    Set<String> names = new LinkedHashSet<>(fieldIndex.keySet());
    names.addAll(unqualified.keySet());
    qualified.values().forEach(mapping -> names.addAll(mapping.keySet()));
    return Set.copyOf(names);
  }

  /**
   * Resolve the canonical field name for the provided column reference.
   *
   * @param qualifier
   *          the table qualifier, may be {@code null}
   * @param columnName
   *          the column name to resolve
   * @param qualifierColumnMapping
   *          a map of normalized qualifier to column name mappings
   * @param unqualifiedColumnMapping
   *          a map of unqualified column names to canonical names
   * @param caseInsensitiveIndex
   *          a fallback case-insensitive index for single-table queries
   * @return the canonical field name to use when reading the record
   * @throws IllegalArgumentException
   *           if the SQL name is ambiguous
   */
  public static String canonicalFieldName(String qualifier, String columnName,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping,
      Map<String, String> caseInsensitiveIndex) {

    Objects.requireNonNull(columnName, "columnName");
    Objects.requireNonNull(caseInsensitiveIndex, "caseInsensitiveIndex");
    String key = normalizeLookupKey(columnName);
    if (key != null && !hasQualifier(qualifier) && "".equals(caseInsensitiveIndex.get(key))) {
      throw SqlExceptions.ambiguousColumn(columnName);
    }
    String canonical = resolveCanonicalFieldName(qualifier, columnName, qualifierColumnMapping,
        unqualifiedColumnMapping, caseInsensitiveIndex);
    // Correlation mappings can contain SQL references instead of physical fields.
    // Rebind a lowercase delimited target through its unquoted source key before
    // reading values when that name exists in the source schema. This includes
    // qualified joins and aggregate input expressions. Only quoted targets are
    // rebound: an unquoted target is a physical field name whose case must be
    // preserved.
    Identifier target = Identifier.of(canonical);
    String sourceKey = target == null || !target.quoted() ? null : alternativeColumnKey(target.lookupKey());
    if (sourceKey != null && caseInsensitiveIndex.containsKey(sourceKey)) {
      canonical = resolveCanonicalFieldName(qualifier, target.text(), qualifierColumnMapping, unqualifiedColumnMapping,
          caseInsensitiveIndex);
    }
    if ("".equals(canonical)) {
      throw SqlExceptions.ambiguousColumn(columnName);
    }
    return canonical;
  }

  /**
   * Resolves qualified, unqualified, and fallback lookup paths.
   *
   * @param qualifier
   *          optional SQL qualifier
   * @param columnName
   *          SQL column identifier
   * @param qualifierColumnMapping
   *          mappings for qualified SQL names
   * @param unqualifiedColumnMapping
   *          mappings for unqualified SQL names
   * @param caseInsensitiveIndex
   *          fallback SQL name index
   * @return the resolved field or the original unresolved identifier
   */
  private static String resolveCanonicalFieldName(String qualifier, String columnName,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping,
      Map<String, String> caseInsensitiveIndex) {
    Objects.requireNonNull(columnName, "columnName");
    Objects.requireNonNull(caseInsensitiveIndex, "caseInsensitiveIndex");

    String normalizedColumn = normalizeLookupKey(columnName);
    if (normalizedColumn == null) {
      return columnName;
    }
    if (hasQualifier(qualifier)) {
      return resolveQualifiedReference(qualifier, columnName, normalizedColumn, qualifierColumnMapping,
          caseInsensitiveIndex);
    }

    if (!qualifierColumnMapping.isEmpty()) {
      // Exact keys take precedence across every source before the
      // quoting-equivalent fallback so correlation mappings that hold quoted
      // SQL references do not shadow unquoted source fields.
      String canonical = resolveVisibleColumn(normalizedColumn, unqualifiedColumnMapping, qualifierColumnMapping,
          caseInsensitiveIndex);
      if (canonical == null) {
        String alternative = alternativeColumnKey(normalizedColumn);
        if (alternative != null) {
          canonical = resolveVisibleColumn(alternative, unqualifiedColumnMapping, qualifierColumnMapping,
              caseInsensitiveIndex);
        }
      }
      if (canonical != null) {
        return canonical;
      }
      throw SqlExceptions.ambiguousColumn(columnName);
    }

    String canonical = equivalentColumn(caseInsensitiveIndex, normalizedColumn);
    return canonical != null ? canonical : columnName;
  }

  /**
   * Resolves a normalized key against the unqualified mapping, the qualifier
   * mappings, and the fallback index using exact key matches only.
   *
   * @param key
   *          normalized column lookup key
   * @param unqualifiedColumnMapping
   *          mappings for unqualified SQL names
   * @param qualifierColumnMapping
   *          mappings for qualified SQL names
   * @param caseInsensitiveIndex
   *          fallback SQL name index
   * @return the bound column or null when the exact key is absent everywhere
   */
  private static String resolveVisibleColumn(String key, Map<String, String> unqualifiedColumnMapping,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> caseInsensitiveIndex) {
    String canonical = unqualifiedColumnMapping.get(key);
    if (canonical != null) {
      return canonical;
    }
    return resolveUnqualified(key, qualifierColumnMapping, caseInsensitiveIndex);
  }

  private static String resolveUnqualified(String normalizedColumn,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> caseInsensitiveIndex) {
    String candidate = null;
    for (Map<String, String> mapping : qualifierColumnMapping.values()) {
      if (mapping == null || mapping.isEmpty()) {
        continue;
      }
      String canonical = mapping.get(normalizedColumn);
      if (canonical == null) {
        continue;
      }
      if (candidate != null && !candidate.equals(canonical)) {
        return null;
      }
      candidate = canonical;
    }
    if (candidate != null) {
      return candidate;
    }
    return caseInsensitiveIndex.get(normalizedColumn);
  }

  /**
   * Resolve the canonical column name for ORDER BY or DISTINCT operations where
   * case-insensitive lookups are sufficient and missing mappings should fall back
   * to the original identifier. The unqualified mapping is consulted even when no
   * qualifier mappings are available to preserve case-insensitive single-table
   * lookups.
   *
   * @param columnName
   *          the column name to resolve (may include quoting)
   * @param qualifier
   *          the table qualifier, may be {@code null}
   * @param qualifierColumnMapping
   *          normalized qualifier mapping as produced by
   *          {@link #normaliseQualifierMapping(Map)}; may be {@code null}
   * @param unqualifiedColumnMapping
   *          normalized unqualified mapping as produced by
   *          {@link #normaliseUnqualifiedMapping(Map)}; may be {@code null}
   * @return the canonical column name if a mapping exists, otherwise the original
   *         {@code columnName}
   */
  public static String canonicalOrderColumn(String columnName, String qualifier,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping) {
    return canonicalOrderColumn(columnName, qualifier, qualifierColumnMapping, unqualifiedColumnMapping, columnName);
  }

  /**
   * Resolves an ordering or projection column, preserving an explicit fallback
   * only when no mapping exists.
   *
   * @param columnName
   *          SQL column identifier
   * @param qualifier
   *          optional table qualifier
   * @param qualifierColumnMapping
   *          normalized qualifier mappings, or null
   * @param unqualifiedColumnMapping
   *          normalized unqualified mappings, or null
   * @param fallback
   *          value to return when no mapping exists
   * @return the mapped field name, even if unchanged, or the fallback
   */
  public static String canonicalOrderColumn(String columnName, String qualifier,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping,
      String fallback) {
    if (columnName == null) {
      return null;
    }
    Map<String, Map<String, String>> qualifierMapping = (qualifierColumnMapping == null)
        ? Map.of()
        : qualifierColumnMapping;
    Map<String, String> unqualifiedMapping = (unqualifiedColumnMapping == null) ? Map.of() : unqualifiedColumnMapping;

    String normalizedColumn = normalizeLookupKey(columnName);
    if (normalizedColumn == null) {
      return fallback;
    }

    if (qualifier != null && !qualifier.isBlank() && !qualifierMapping.isEmpty()) {
      String canonical = resolveQualifiedOrderColumn(normalizedColumn, qualifier, qualifierMapping);
      if (canonical != null) {
        return canonical;
      }
    }

    String canonical = equivalentColumn(unqualifiedMapping, normalizedColumn);
    if (canonical != null) {
      return canonical;
    }

    return fallback;
  }

  /**
   * Normalizes the qualifier mapping so lookups can be performed with
   * case-insensitive qualifiers and column names.
   *
   * @param source
   *          the raw qualifier mapping from the join reader
   * @return an immutable map using normalized qualifiers and column names
   */
  public static Map<String, Map<String, String>> normaliseQualifierMapping(Map<String, Map<String, String>> source) {
    if (source == null || source.isEmpty()) {
      return Map.of();
    }
    Map<String, Map<String, String>> normalized = new HashMap<>();
    for (Map.Entry<String, Map<String, String>> entry : source.entrySet()) {
      String qualifier = normalizeLookupKey(entry.getKey());
      if (qualifier == null) {
        continue;
      }
      Map<String, String> inner = new HashMap<>();
      Map<String, String> value = entry.getValue();
      if (value != null) {
        for (Map.Entry<String, String> innerEntry : value.entrySet()) {
          String columnKey = normalizeLookupKey(innerEntry.getKey());
          if (columnKey != null) {
            inner.put(columnKey, innerEntry.getValue());
          }
        }
      }
      normalized.put(qualifier, Map.copyOf(inner));
    }
    return Map.copyOf(normalized);
  }

  /**
   * Normalizes unqualified column mappings to ensure case-insensitive lookups.
   *
   * @param source
   *          the raw mapping provided by the join reader
   * @return an immutable map keyed by lower-cased column names
   */
  public static Map<String, String> normaliseUnqualifiedMapping(Map<String, String> source) {
    if (source == null || source.isEmpty()) {
      return Map.of();
    }
    Map<String, String> normalized = new HashMap<>();
    for (Map.Entry<String, String> entry : source.entrySet()) {
      String key = normalizeLookupKey(entry.getKey());
      if (key != null) {
        normalized.put(key, entry.getValue());
      }
    }
    return Map.copyOf(normalized);
  }

  /**
   * Determine whether the provided qualifier should participate in the resolution
   * process.
   *
   * @param qualifier
   *          optional table qualifier from the SQL statement
   * @return {@code true} when the qualifier contains non-blank characters
   */
  private static boolean hasQualifier(String qualifier) {
    return qualifier != null && !qualifier.isBlank();
  }

  /**
   * Resolve a column reference that includes a table qualifier.
   *
   * @param qualifier
   *          the qualifier provided by the SQL statement
   * @param columnName
   *          the original column identifier
   * @param normalizedColumn
   *          the normalized lookup key for {@code columnName}
   * @param qualifierColumnMapping
   *          normalized qualifier mapping supplied by the reader
   * @param caseInsensitiveIndex
   *          fallback mapping used for single-table queries
   * @return the canonical field name for the column
   */
  private static String resolveQualifiedReference(String qualifier, String columnName, String normalizedColumn,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> caseInsensitiveIndex) {
    String normalizedQualifier = normalizeLookupKey(qualifier);
    if (normalizedQualifier == null) {
      throw new IllegalArgumentException("Unknown column '" + columnName + "' for qualifier '" + qualifier + "'");
    }

    Map<String, String> mapping = qualifierColumns(qualifierColumnMapping, normalizedQualifier);
    if (mapping == null || mapping.isEmpty()) {
      String fallback = equivalentColumn(caseInsensitiveIndex, normalizedColumn);
      if ("".equals(fallback)) {
        throw SqlExceptions
            .syntaxFailure("Unknown table qualifier '" + qualifier + "' for column '" + columnName + "'");
      }
      if (fallback != null) {
        return fallback;
      }
      throw new IllegalArgumentException("Unknown column '" + columnName + "' for qualifier '" + qualifier
          + "' (available columns: " + caseInsensitiveIndex.keySet() + ")");
    }

    String canonical = equivalentColumn(mapping, normalizedColumn);
    if (canonical != null) {
      return canonical;
    }
    throw new IllegalArgumentException("Unknown column '" + columnName + "' for qualifier '" + qualifier
        + "' (available columns: " + mapping.keySet() + ")");
  }

  /**
   * Resolve the canonical column for ORDER BY/DISTINCT clauses where a qualifier
   * is present.
   *
   * @param normalizedColumn
   *          the normalized column lookup key
   * @param qualifier
   *          the qualifier provided in the SQL statement
   * @param qualifierMapping
   *          normalized qualifier mapping supplied by the reader
   * @return the canonical column name or {@code null} when not found
   */
  private static String resolveQualifiedOrderColumn(String normalizedColumn, String qualifier,
      Map<String, Map<String, String>> qualifierMapping) {
    String normalizedQualifier = normalizeLookupKey(qualifier);
    if (normalizedQualifier == null) {
      return null;
    }
    Map<String, String> mapping = qualifierColumns(qualifierMapping, normalizedQualifier);
    if (mapping.isEmpty()) {
      return null;
    }
    return equivalentColumn(mapping, normalizedColumn);
  }

  private static boolean looksLikeLookupKey(String value) {
    if (value == null || value.length() < 2) {
      return false;
    }
    char prefix = Character.toUpperCase(value.charAt(0));
    return (prefix == 'U' || prefix == 'Q') && value.charAt(1) == ':';
  }

  private static String normalizeLookupKey(String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    if (trimmed.isEmpty()) {
      return null;
    }
    if (looksLikeLookupKey(trimmed)) {
      String prefix = trimmed.substring(0, 2).toUpperCase(Locale.ROOT);
      String body = trimmed.substring(2);
      if ("U:".equals(prefix)) {
        return "U:" + body.toLowerCase(Locale.ROOT);
      }
      if ("Q:".equals(prefix)) {
        return "Q:" + body;
      }
      return null;
    }
    return Identifier.lookupKey(trimmed);
  }

  /**
   * Looks up a qualifier, honoring exact mappings before equivalent lowercase
   * names.
   *
   * @param mappings
   *          normalized qualifier-to-column mappings
   * @param qualifier
   *          raw SQL qualifier or normalized lookup key
   * @return the qualifier's columns, or an empty map if it is unknown
   */
  public static Map<String, String> qualifierColumns(Map<String, Map<String, String>> mappings, String qualifier) {
    return qualifierColumns(mappings, qualifier, null);
  }

  /**
   * Resolves a qualifier and optionally rejects conflicting equivalent mappings.
   * Ambiguity detection requires canonical field names unique across inputs.
   *
   * @param <E>
   *          exception type chosen by the caller
   * @param mappings
   *          normalized qualifier-to-column mappings
   * @param qualifier
   *          raw SQL qualifier or normalized lookup key
   * @param ambiguity
   *          factory invoked only for conflicting mappings, or null to prefer an
   *          exact mapping
   * @return the qualifier's columns, or an empty map if it is unknown
   * @throws E
   *           if equivalent qualifiers have conflicting mappings and a factory is
   *           provided
   */
  public static <E extends Exception> Map<String, String> qualifierColumns(Map<String, Map<String, String>> mappings,
      String qualifier, Supplier<E> ambiguity) throws E {
    String key = normalizeLookupKey(qualifier);
    if (key == null) {
      return Map.of();
    }
    Map<String, String> columns = mappings.get(key);
    String alternative = alternativeQualifierKey(key);
    Map<String, String> equivalent = alternative == null ? null : mappings.get(alternative);
    // Unique canonical fields mean equal mappings identify the same input.
    if (ambiguity != null && columns != null && equivalent != null && !columns.equals(equivalent)) {
      throw ambiguity.get();
    }
    if (columns == null) {
      columns = equivalent;
    }
    return columns == null ? Map.of() : columns;
  }

  /**
   * Alias for {@link #alternativeColumnKey(String)} kept for qualifier lookup
   * call sites. Exact mappings take precedence; quoted mixed-case names have no
   * fallback.
   *
   * @param key
   *          normalized qualifier lookup key
   * @return equivalent key, or null when no fallback is allowed
   */
  public static String alternativeQualifierKey(String key) {
    return alternativeColumnKey(key);
  }

  /**
   * Finds the equivalent identifier key with the opposite quoting form. A quoted
   * lowercase name is equivalent to its unquoted form and vice versa; quoted
   * mixed-case names have no fallback.
   *
   * @param normalizedColumn
   *          normalized column or qualifier lookup key
   * @return the fallback key with the opposite quoting form, or null when no
   *         fallback is allowed
   */
  public static String alternativeColumnKey(String normalizedColumn) {
    if (normalizedColumn == null || normalizedColumn.length() <= 2) {
      return null;
    }
    String body = normalizedColumn.substring(2);
    String lowerCase = body.toLowerCase(Locale.ROOT);
    if (!body.equals(lowerCase)) {
      return null;
    }
    if (normalizedColumn.startsWith("Q:")) {
      return "U:" + lowerCase;
    }
    if (normalizedColumn.startsWith("U:")) {
      return "Q:" + lowerCase;
    }
    return null;
  }

  /**
   * Resolves a normalized column key against a column mapping, preferring the
   * exact key before the quoting-equivalent form. Ambiguity between both quoting
   * forms is marked in the mapping itself, e.g. by
   * {@link MaterializedNames#lookupIndex(org.apache.avro.Schema)}.
   *
   * @param mapping
   *          column mapping keyed by normalized lookup keys
   * @param normalizedColumn
   *          normalized column lookup key
   * @return the bound column, the empty string ambiguity marker, or null when
   *         neither form is present
   */
  public static String equivalentColumn(Map<String, String> mapping, String normalizedColumn) {
    if (mapping == null || normalizedColumn == null) {
      return null;
    }
    String canonical = mapping.get(normalizedColumn);
    if (canonical != null) {
      return canonical;
    }
    String alternative = alternativeColumnKey(normalizedColumn);
    return alternative == null ? null : mapping.get(alternative);
  }

  /**
   * Tests whether a key set contains a lookup key or its quoting-equivalent form.
   *
   * @param keys
   *          normalized lookup keys, or null
   * @param key
   *          normalized lookup key, or null
   * @return true when the key or its opposite quoting form is present
   */
  public static boolean containsEquivalentKey(Set<String> keys, String key) {
    if (keys == null || key == null) {
      return false;
    }
    if (keys.contains(key)) {
      return true;
    }
    String alternative = alternativeColumnKey(key);
    return alternative != null && keys.contains(alternative);
  }

  /**
   * Maps a lookup key to its equivalence group key so keys that resolve to the
   * same column share one group. Delimited lowercase names group with unquoted
   * lowercase names, while delimited mixed-case names keep their own group.
   *
   * @param lookupKey
   *          normalized column lookup key, or null
   * @return equivalence group key, or null when the input is null
   */
  static String canonicalGroupKey(String lookupKey) {
    if (lookupKey != null && lookupKey.startsWith("Q:")) {
      String alternative = alternativeColumnKey(lookupKey);
      if (alternative != null) {
        return alternative;
      }
    }
    return lookupKey;
  }
}
