# SQL reference

This page describes the SQL that JParq supports and how it behaves in detail. For an overview, see the
[README](../README.md). For Parquet-specific behavior such as predicate pushdown, see
[Parquet files and Hugging Face datasets](parquet-and-hugging-face.md).

JParq follows the SQL standard (SQL:2016 and earlier) for read queries. Where it deviates, the deviation is a bug and
is listed under [known deviations and open issues](#known-deviations-and-open-issues).

## Contents

- [Supported statements and clauses](#supported-statements-and-clauses)
- [Functions](#functions)
- [Name resolution](#name-resolution)
- [Subqueries](#subqueries)
- [Grouping and aggregation](#grouping-and-aggregation)
- [CTEs, derived tables, LATERAL, and UNNEST](#ctes-derived-tables-lateral-and-unnest)
- [Set operations](#set-operations)
- [Data types](#data-types)
- [Literals and parameters](#literals-and-parameters)
- [JDBC result values](#jdbc-result-values)
- [Statement cancellation](#statement-cancellation)
- [Errors and SQLStates](#errors-and-sqlstates)
- [Known deviations and open issues](#known-deviations-and-open-issues)

---

## Supported statements and clauses

### SELECT

- `*` and qualified wildcards (`table.*`)
- Column and table aliases, including computed expressions with aliases (`SELECT mpg * 2 AS double_mpg`)
- Quoted identifiers using "double quotes", as the SQL standard specifies
- `DISTINCT`
- `CASE` expressions; see [CASE](#case)
- Line (`--`) and block (`/* */`) comments

**Omitted `FROM`.** Literal and computed expressions can omit `FROM`, including recursive CTE anchors. The implicit
input is one row; `WHERE` and row limits still apply.

- Column references and wildcards (`*` and `table.*`) are rejected when `FROM` is omitted.
- Correlated scalar and `EXISTS` subqueries can omit `FROM`.
- `LATERAL` inputs that reference outer columns still require an explicit input, such as
  `LATERAL (SELECT e.id * 2 AS d FROM (VALUES (1)) v(z)) x`.

### WHERE

- `BETWEEN`, `IN`, `LIKE`, and `SIMILAR TO`
- `AND`, `OR`, and `NOT`
- Comparison operators `=`, `!=`, `<>`, `<`, `>`, `<=`, `>=`
- `IS NULL` and `IS NOT NULL`
- `EXISTS`, `IN`, and quantified comparisons (`ANY`, `SOME`, `ALL`) over subqueries and arrays; see
  [quantified comparisons](#quantified-comparisons)

Expressions skipped by filtering or `CASE` branch selection are not evaluated.

### ORDER BY

Multiple sort keys with `ASC`/`DESC` and optional `NULLS FIRST`/`NULLS LAST`. A bare output name resolves
against the SELECT list first. Inside an expression, input columns take precedence, including when a SELECT
alias has the same name. In grouped queries, an input-column operand outside an aggregate must be
grouped; otherwise ORDER BY fails with SQLState `42803`, even if an output alias shares that name.
In `DISTINCT` queries, ORDER BY keys must be in-range positions, output names, expressions that match a
select-list item as a whole, or expressions over result columns. Keys are validated as written: an
unqualified name that is not an input column denotes a result column, and diagnostics report keys with
their written qualifiers. Keys that still reference input columns after that rewriting fail with SQLState
`42000` (7.13 SR 28 d); this includes references correlated to input columns inside nested queries
(`ORDER BY (SELECT MAX(m2.mpg) FROM mtcars m2 WHERE m2.gear = mtcars.gear)`), window specifications the
select list does not expose as a whole (`ROW_NUMBER() OVER (ORDER BY cyl)`) even when the window's
columns denote result columns, and aggregate specifications the select list does not expose as a whole
(`ORDER BY COUNT(*)`, 7.13 SR 28 b).
As an extension, an otherwise unresolved name may refer to a deterministic SELECT
alias, including grouped aggregates (for example,
`SELECT cyl, SUM(mpg) AS s FROM mtcars GROUP BY cyl ORDER BY s * 2`).
Expression references to aliases containing window functions, RAND/RANDOM, or subqueries are rejected with
SQLState `42000`; use a derived table or CTE to expose their computed values as input columns. See
[column labels and ambiguity](#column-labels-and-ambiguity) for how output names are resolved.

### Row limiting

- Standard `OFFSET ... FETCH FIRST/NEXT ... ROWS ONLY`
- `LIMIT` and `OFFSET`, including the PostgreSQL shorthand `LIMIT n OFFSET m`
- MySQL-style `LIMIT offset, count` is rejected with SQLState `0A000`; use `OFFSET` and `LIMIT`.
- `WITH TIES` retains the peers of the last retained row under the sort specifications (7.13 GR 7 d
  i; peers are rows whose ORDER BY keys compare equal, 10.10 GR 1 i). `WITH TIES` requires an
  `ORDER BY` clause in the same query (7.13 SR 32) and is rejected with SQLState `42000` without one.
- `PERCENT` bounds the window by `CEILING(FFP * LOCT / 100)`, where LOCT is the cardinality before
  the OFFSET removal (7.13 GR 7 b ii, NOTE 251). A percentage above the cardinality clamps to the
  full result, and `FETCH FIRST n PERCENT ROWS WITH TIES` applies both rules.
- Combining `LIMIT` with `FETCH` is non-standard; the `LIMIT` row count acts as a hard cap on the
  final result, so `WITH TIES` peers never extend the result beyond the `LIMIT` row count. The 7.13
  Format puts the `<result offset clause>` before the `<fetch first clause>`; a `LIMIT` or `OFFSET`
  written after the set-level `FETCH` is not yet rejected but applied, tracked in
  [#758](https://github.com/Alipsa/JParq/issues/758) (the parser keeps the trailing clause,
  [JSQLParser/JSqlParser#3037](https://github.com/JSQLParser/JSqlParser/issues/3037)). Prefer the
  standard `OFFSET`-before-`FETCH` ordering.
- `WITH TIES` and `PERCENT` on `VALUES` queries remain rejected with SQLState `0A000`; row limiting
  on `VALUES` is tracked in [#754](https://github.com/Alipsa/JParq/issues/754).

Row counts accept non-negative integer literals and bound JDBC parameters up to `2147483647`. A
row count of zero, literal or computed, yields an empty result; the 7.13 GR 7 c data exception for
a count below one is not raised (tracked in
[#757](https://github.com/Alipsa/JParq/issues/757)).

| Row count | Result |
| --- | --- |
| Integral numeric parameters such as `2.0` and `BigDecimal("2.00")` | Accepted |
| Character parameters such as `"2"` or `'2'` | Accepted |
| Invalid numeric strings | SQLState `22018` |
| Other non-numeric parameters | `2201X` for `OFFSET`, `2201W` for `LIMIT`/`FETCH` |
| Values above `2147483647` | `22003` |
| Negative counts, and NULL, fractional, or non-finite numeric parameters | `SQLDataException`: `2201X` for `OFFSET`, `2201W` for `LIMIT`/`FETCH` |
| Other expressions (bitwise NOT, arithmetic, subqueries, literal `NULL`) | `42000` |

A `FETCH ... PERCENT` parameter accepts any non-negative numeric value, fractional included; the
ceiling formula above rounds it. PERCENT literals take the value of their literal type: an
approximate numeric literal (text with an exponent) takes its approximate value, so a magnitude
that underflows `DOUBLE`, such as `1e-400`, is the rounded zero (ISO/IEC 9075-2 5.3 GR 5) and
behaves like `0e0` (currently no rows instead of `2201W`,
[#757](https://github.com/Alipsa/JParq/issues/757)); an exact literal without an exponent parses
exactly, so a decimal with hundreds of leading fractional zeros keeps its tiny nonzero value. A
magnitude
that overflows `DOUBLE`, such as `1e400`, is an approximate numeric literal whose value violates the
approximate range (ISO/IEC 9075-2 5.3 SR 23, NOTE 111) and is rejected as a syntax error (`42000`)
at prepare time before this path sees it. Values outside (0, 100] clamp to the engine bounds without
changing the result, for literals and parameters alike: a percentage at or above 100 retains the
full result, and any positive percentage down to `1E-12` retains a single row. Invalid text is
`22018`, and a negative or NULL value is `2201W`.

### Joins

`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `NATURAL`, and self joins, with `ON`, `USING`, or natural join keys.
`INNER`/`LEFT`/`RIGHT`/`FULL` and bare `JOIN` require an `ON` or `USING` clause (`7.7` format); omitting it raises
`42000`. `ON` conditions can reference only columns from inputs joined so far.

**`NATURAL JOIN`**

- Equivalent to a `USING` join over all common column names (7.7 SR 9): `NATURAL LEFT`, `NATURAL RIGHT`, and
  `NATURAL FULL [OUTER]` joins are supported. A common column is exposed once with `COALESCE` of the two inputs.
  A common column name must match exactly one field on each side (duplicates raise `42702`). The spelling
  `NATURAL INNER JOIN` is currently rejected with `42000` because JSqlParser drops its `NATURAL` flag (#792).
- Result column order is common columns (in left column order), then remaining left columns, then remaining right
  columns. If there are no common columns, the join has Cartesian-product matching (GR 1.c).
- A `NATURAL JOIN` cannot specify `ON` or `USING` and cannot be a `CROSS JOIN`; violations raise SQLState `42000`.

**`JOIN ... USING (x)`**

- Unqualified `x` and `SELECT *` expose one merged key.
- Qualified references such as `a.x` and `b.x`, including `a.*` and `b.*`, keep their input values and return NULL
  when that input is absent from an outer-join row.
- Later joins using `x` match against the accumulated merged key.
- Grouping by merged `x` does not group the separate input keys `a.x` or `b.x`; select those only when they are
  also grouped or aggregated.
- `SELECT x, a.x ... ORDER BY x` has an ambiguous output label; use distinct aliases or a positional reference.

**Parenthesized join groups**

- Nested join order is preserved, including outer-join NULL extension.
- Unaliased groups expose their inputs' qualifiers. A group alias exposes the group's output columns instead.
- For aliased inputs, groups expose only the aliases, not the real table names.
- Qualified wildcards such as `g.*` currently require distinct output labels for any aliased join input, including
  groups, derived tables, and CTEs. Duplicate labels raise SQLState `42000`; give the input unique positional column
  aliases, such as `g(x, y)`, to expand them.
- See [predicate pushdown](parquet-and-hugging-face.md#joins-sampling-and-projections) for performance notes.

### Subquery support

Subqueries are supported in the `SELECT`, `FROM`, `WHERE`, and `HAVING` clauses:

```sql
-- SELECT clause: returns a single value
SELECT first_name,
       (SELECT department_name FROM departments
        WHERE departments.department_id = employees.department_id) AS department_name
FROM employees;

-- FROM clause: a derived table
SELECT *
FROM (SELECT first_name, salary FROM employees WHERE salary > 5000) AS "high_salaried";

-- WHERE clause: filters rows
SELECT first_name
FROM employees
WHERE department_id IN (SELECT department_id FROM departments WHERE location_id > 1500);

-- HAVING clause: filters groups
SELECT department_id, AVG(salary)
FROM employees
GROUP BY department_id
HAVING AVG(salary) > (SELECT AVG(salary) FROM employees);
```

Derived tables can contain `UNION`, `UNION ALL`, `INTERSECT`, and `EXCEPT` (including `ALL` variants), nested set
operations, and `LATERAL` inputs. Inner ordering and row bounds apply before the consuming query. Table-free
`SELECT` and set-operation derived tables may omit a table alias in joins; reference their output columns by
unqualified name when unambiguous. Multiple `VALUES` inputs still require aliases.

See [Subqueries](#subqueries) for scoping and evaluation rules.

### GROUP BY and HAVING

- Aggregates, `COUNT(*)`, and `CASE` expressions in `GROUP BY` and `SELECT`
- `HAVING` with conditions, subqueries, and quantified comparisons
- `GROUPING SETS`, `ROLLUP`, and `CUBE`

See [Grouping and aggregation](#grouping-and-aggregation).

### Set operation support

`UNION`, `UNION ALL`, `INTERSECT`, `INTERSECT ALL`, `EXCEPT`, `EXCEPT ALL`, and nested set operations. See
[Set operations](#set-operations).

### Common table expressions

`WITH` and `WITH RECURSIVE`. See [CTEs, derived tables, LATERAL, and UNNEST](#ctes-derived-tables-lateral-and-unnest).

### Window functions

| Kind | Functions |
| --- | --- |
| Ranking | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`, `NTILE` |
| Aggregate | `SUM`, `AVG`, `MIN`, `MAX`, `COUNT` |
| Navigation | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` |

- Unsupported function names used with `OVER` in `SELECT` lists raise `SQLSyntaxErrorException` with SQLState
  `42000`, naming the function. Validation outside `SELECT` lists is tracked in
  [#350](https://github.com/Alipsa/JParq/issues/350).
- `WITHIN GROUP` clauses in `SELECT` lists are unsupported, with or without `OVER`, and raise SQLState `42000`
  ([#473](https://github.com/Alipsa/JParq/issues/473)).
- Window functions in grouped queries are rejected during preparation with SQLState `42000`; separate inner queries
  keep their own window function scope.

### Table sources

- Parquet tables, with optional schema qualification
- Derived tables, `LATERAL` derived tables, `UNNEST` (with or without a table wrapper), and `VALUES` table
  constructors
- `TABLESAMPLE ... REPEATABLE (...)`; see [predicate pushdown](parquet-and-hugging-face.md#joins-sampling-and-projections)
- `INFORMATION_SCHEMA.TABLES` and `INFORMATION_SCHEMA.COLUMNS`

---

## Functions

| Category | Functions |
| --- | --- |
| Aggregate | `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `STRING_AGG` |
| Numeric | `ABS`, `CEIL`/`CEILING`, `FLOOR`, `ROUND`, `SQRT`, `TRUNCATE`/`TRUNC`, `MOD`, `POWER`/`POW`, `EXP`, `LOG`, `LOG10`, `RAND`/`RANDOM`, `SIGN`, `SIN`, `COS`, `TAN`, `COT`, `ASIN`, `ACOS`, `ATAN`, `ATAN2`, `DEGREES`, `RADIANS`, `PI` |
| Conditional | `CASE`, `COALESCE`, `NULLIF` |
| Conversion | `CAST`, `CONVERT` |
| Date and time | `CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`, `LOCALTIME`, `LOCALTIMESTAMP`, `EXTRACT`, `TIMESTAMPADD`, `TIMESTAMPDIFF` |
| Constructors | `ARRAY`, `JSON_OBJECT`, `JSON_ARRAY` |
| JSON | `JSON_VALUE`, `JSON_QUERY` |
| String | See [string functions](#string-functions) |

Unknown or unsupported scalar functions and expression types raise `SQLSyntaxErrorException` with SQLState `42000`
when evaluated, instead of returning their SQL text as a value. Function names are not checked against an allow
list during preparation, so the error can occur during execution, materialization, or a result set getter.

### NULLIF and COALESCE

- `COALESCE(a, b, ...)` returns the first non-null argument.
- `NULLIF(a, b)` returns NULL when its arguments compare equal, otherwise the first argument. This includes the case
  where the comparison is UNKNOWN because an argument is NULL.

### CAST and CONVERT

- `CONVERT(... USING charset)` performs character set conversion, as in the SQL standard.
- Without `USING`, cast-style `CONVERT` performs data type conversion (a common extension) and shares `CAST`'s
  declaration checks. Use target-first syntax for NULL inputs; see
  [#465](https://github.com/Alipsa/JParq/issues/465).
- See [Data types](#data-types) for cast rules per type.
- Numeric operands cannot be cast to `DATE`, `TIME`, or `TIMESTAMP` (including zone clauses and the
  `DATETIME` alias). Such casts raise SQLState `42000`; numbers are not interpreted as epoch milliseconds.
  This also applies to cast-style `CONVERT` and typed numeric NULLs. Untyped NULLs retain SQL NULL semantics.

### TIMESTAMPADD and TIMESTAMPDIFF

Both accept all nine JDBC `SQL_TSI_*` interval constants, as native calls or `{fn ...}` escapes, with or without
`FROM`. Each constant also accepts its unprefixed keyword form (`DAY` for `SQL_TSI_DAY`, and so on); `FRAC_SECOND`
counts nanoseconds and the other units range from seconds through years. A quoted or qualified identifier in the
unit position remains a column reference.

### String functions

`||` concatenates strings and binary values, with NULL propagation.

| Function | Description | Example |
| --- | --- | --- |
| `CHAR_LENGTH(s)`, `CHARACTER_LENGTH(s)` | Number of characters | `CHAR_LENGTH('hello')` → `5` |
| `OCTET_LENGTH(s)` | Number of bytes (UTF-8 for text) | `OCTET_LENGTH('Å')` → `2` |
| `POSITION(sub IN s)` | 1-based position of `sub` in `s` | `POSITION('l' IN 'hello')` → `3` |
| `SUBSTRING(s FROM start [FOR length])` | Substring | `SUBSTRING('abcdef' FROM 2 FOR 3)` → `'bcd'` |
| `CONCAT(s1, s2, ...)` | Concatenates two or more strings | `CONCAT('a', 'b', 'c')` → `'abc'` |
| `UPPER(s)`, `LOWER(s)` | Case conversion | `UPPER('sql')` → `'SQL'` |
| `TRIM([LEADING \| TRAILING \| BOTH] [chars] FROM s)` | Removes characters from the ends | `TRIM(BOTH 'x' FROM 'xaxx')` → `'a'` |
| `LPAD(s, length [, fill])` | Pads on the left (SQL:2008 optional) | `LPAD('42', 5, '0')` → `'00042'` |
| `RPAD(s, length [, fill])` | Pads on the right (SQL:2008 optional) | `RPAD('42', 5, '0')` → `'42000'` |
| `OVERLAY(s PLACING r FROM start [FOR length])` | Replaces part of `s` with `r` | `OVERLAY('abcdef' PLACING 'xyz' FROM 3 FOR 2)` → `'abxyzef'` |
| `REPLACE(s, search, replacement)` | Replaces all occurrences (SQL:2008) | `REPLACE('banana', 'na', 'xy')` → `'baxyxy'` |
| `s COLLATE collation` | Applies a collation | `'abc' COLLATE "sv_SE"` |
| `s SIMILAR TO pattern` | SQL regular expression match | `'cab' SIMILAR TO 'c(a\|o)b'` → `TRUE` |
| `REGEXP_LIKE(s, pattern [, flags])` | Regular expression match; flag `'i'` is case-insensitive | `REGEXP_LIKE('AbC', 'abc', 'i')` → `TRUE` |
| `NORMALIZE(s [USING form])` | Unicode normalization (SQL:2016) | `NORMALIZE('é')` → `'é'` |
| `STRING_AGG(expr, separator)` | Aggregates values into one string | `STRING_AGG(name, ', ')` → `'Alice, Bob, Carol'` |
| `UNICODE(s)` | Code point of the first character | `UNICODE('A')` → `65` |
| `CHAR(code)` | Character for a code point | `CHAR(65)` → `'A'` |

More `SIMILAR TO` and `REGEXP_LIKE` examples:

```sql
'cat' SIMILAR TO '(cat|dog)'              -- TRUE
'cab' SIMILAR TO 'c(a|e)b'                -- FALSE
'abc' SIMILAR TO 'a%'                     -- TRUE
REGEXP_LIKE('abc123', '^[a-z]+[0-9]+$')   -- TRUE
REGEXP_LIKE('cat', 'dog|cat')             -- TRUE
```

`STRING_AGG ... WITHIN GROUP (ORDER BY ...)` is unsupported and raises SQLState `42000`
([#473](https://github.com/Alipsa/JParq/issues/473)).

`LENGTH` is an alias of the character-only `CHAR_LENGTH`. For binary operands, see
[character and binary types](#character-and-binary-types).

**Non-standard extensions:**

| Function | Description | Example |
| --- | --- | --- |
| `LEFT(s, n)` | Leftmost characters | `LEFT('abcdef', 3)` → `'abc'` |
| `RIGHT(s, n)` | Rightmost characters | `RIGHT('abcdef', 2)` → `'ef'` |
| `LTRIM(s)` | Trims leading spaces | `LTRIM(' hi')` → `'hi'` |
| `RTRIM(s)` | Trims trailing spaces | `RTRIM('hi ')` → `'hi'` |
| `ASCII(s)` | ASCII code of the first character | `ASCII('A')` → `65` |
| `LOCATE(sub, s [, start])` | Position of `sub`, from an optional start | `LOCATE('c', 'abcabc', 3)` → `3` |
| `REPEAT(s, n)` | Repeats a string | `REPEAT('a', 4)` → `'aaaa'` |
| `SPACE(n)` | String of `n` spaces | `SPACE(5)` → `'     '` |
| `INSERT(s, start, length, r)` | Replaces `length` characters at `start` with `r` | `INSERT('abcdef', 3, 2, 'XYZ')` → `'abXYZef'` |
| `SOUNDEX(s)` | Soundex phonetic code | `SOUNDEX('Robert')` → `'R163'` |
| `DIFFERENCE(s1, s2)` | Soundex similarity (0–4) | `DIFFERENCE('Smith', 'Smyth')` → `4` |

### JSON functions

`JSON_VALUE`, `JSON_QUERY`, `JSON_OBJECT`, and `JSON_ARRAY` are string-returning functions standardized in
SQL:2016–2023.

**Paths in `JSON_VALUE` and `JSON_QUERY`:**

- Double-quoted member names are supported, including spaces, dots, brackets, and JSON string escapes such as `\"`,
  `\\`, and `\u0061`. For example, `JSON_VALUE('{"a b":1}', '$."a b"')` returns `1`.
- All member steps require a leading dot: use `$.a` or `$."a"`; `$a`, `$ a`, `$"a"`,
  and `$.a[0]b` raise errors. Whitespace between steps does not replace the dot.
- Leading and trailing whitespace and whitespace between path tokens are ignored. The parser uses ECMAScript
  [WhiteSpace](https://262.ecma-international.org/15.0/#sec-white-space) and
  [LineTerminator](https://262.ecma-international.org/15.0/#sec-line-terminators) characters:
  Unicode space separators (including NBSP), tab, vertical tab,
  form feed, LF, CR, U+2028, U+2029, and U+FEFF. Other control characters are not whitespace. For example,
  `$.a .b`, `$.a [1]`, and `$. "a"` work like their compact forms. Whitespace inside quoted names is preserved;
  unquoted names containing whitespace must be quoted (`$."a b"`, not `$.a b`).
- `$."a"` matches the key `a`. To select a key containing literal quotes, escape them: `$."\"a\""`.
  (**Behavior change:** earlier versions matched a key containing the literal quotes.)
- A dot must be followed by a member name; empty names must be quoted (`$.""`).
- Missing members return NULL for supported paths.
- Numeric array indexes are zero-based integers. An optional `+` sign is accepted (`[+1]` selects the second
  element). Negative indexes such as `[-1]` always return NULL; they do not count from the end of the array.
  Subscripts ignore the same surrounding whitespace as other path tokens.
- In the default lax behavior, array steps wrap non-array values as one-element arrays. For example,
  `$.a[*]`, `$.a[0]`, `$.a[last]`, and `$.a[0 to 2]` all select `1` from `{"a":1}`.
- Array steps support `[*]` (all elements), `[last]` (the final element), offsets such as `[last-1]`,
  inclusive ranges such as `[0 to 2]` and `[last-1 to last]`, and comma-separated selections such as `[0,last]`.
  Numeric literals of any length are accepted and parsed with saturating arithmetic; endpoints outside the array
  are clipped, and descending ranges have no matches. Whitespace is allowed
  between subscript tokens, including around the sign in `last - 1`.
- Subsequent steps apply to every selected item. Both functions return NULL if the complete path selects zero
  or multiple items (the default SQL/JSON behavior without an array wrapper). A single selected JSON array
  remains one item and is returned intact by `JSON_QUERY`.
- Intermediate selections are limited to 100,000 items per path step, including duplicates. From the first
  nonterminal array step onward, item/range evaluations share one cumulative budget over the complete path,
  including terminal steps and ranges that select nothing. The cumulative budget defaults to 100,000.
  For example, `$[*][0].x` on 100,000 elements exceeds the default work budget: `[*]` costs 1 and `[0]` costs 100,000.
  Set the JVM system property `-Djparq.json.maxIntermediateItems=200000` to change both limits to a positive
  integer. The property is read only at the first nonterminal array step and reused for the remainder of that
  evaluation. Paths with no intermediate array step do not consult the property. This process-wide budget
  covers JDBC and direct JSON function calls; it is not a connection property.
  Exceeding either limit raises `SQLException` with SQLState `54000`; an invalid setting uses `HY024`. Both
  diagnostics include the property name. Each range's size is checked before its items are collected;
  nonterminal item/range combinations are checked against the remaining cumulative budget before iteration.
  A terminal array step needs at most two items to determine whether the result is a singleton and does not
  expand the rest of the selection.
- Numeric subscript literals accept ASCII digits only. Leading-zero validation remains tracked in
  [#496](https://github.com/Alipsa/JParq/issues/496).
- Malformed quoted members and invalid subscripts raise `SQLException` when evaluated, even after a missing
  member. Invalid subscripts include the bracket contents in the diagnostic.

**Constructors (`JSON_OBJECT`, `JSON_ARRAY`):**

- Struct values are embedded as JSON objects, and SQL `ARRAY` values (stored or constructed) as JSON arrays,
  recursively. NULL elements become JSON `null`, and empty arrays become `[]`.
- Strings inside arrays and maps remain JSON strings, even when their text looks like JSON. This includes strings
  returned by JSON constructors inside an SQL `ARRAY`: `JSON_ARRAY(ARRAY[JSON_OBJECT(KEY 'a' VALUE 1)])` returns
  `[["{\"a\":1}"]]`.
- Direct constructor arguments keep the heuristic that embeds JSON-looking text as JSON.
- Temporal values become ISO-8601 JSON strings. TIME includes seconds; explicit SQL fractional precision
  retains trailing zeros (for example, `TIME '01:02:03.120'` becomes `"01:02:03.120"`). TIME WITH TIME ZONE
  values print their cast or storage declaration's precision the same way the character text does; a value
  without a precision declaration keeps the ISO offset form. JSON uses one offset style throughout — a zero
  offset prints as `Z`, any other as `±HH:MM` — so a declared and an undeclared offset time never mix
  styles in one document; character text keeps the SQL literal offset `±HH:MM`, including `+00:00`.
  UTC-adjusted timestamps use UTC with a `Z` suffix, and local timestamps retain their wall-clock fields without
  a zone suffix, including literals, casts, arithmetic, subqueries, and materialized local columns.
  For example, a UTC-adjusted timestamp of 1,700,000,000,000 epoch milliseconds becomes
  `"2023-11-14T22:13:20Z"` in every JVM time zone. These rules also apply within arrays and structs.
- Temporal combinations use their SQL result type consistently in JSON, JDBC, and materialization.
  UTC-adjusted and local Parquet timestamp columns both expose JDBC `TIMESTAMP` (without time zone).
  Combining them in `CASE`, `COALESCE`, ARRAY elements, or set operations retains `TIMESTAMP`; JSON
  renders the common local fields without an offset. UTC source fields use their JDBC wall-clock view
  in such combinations, which reflects the JVM time zone. UTC-only results retain their UTC instant.
  An actual `TIMESTAMP WITH TIME ZONE` operand produces a common offset-bearing result: local values
  acquire the SQL-session displacement, and UTC sources retain their instant. The same rule applies
  to local and offset-bearing TIME values in ARRAY constructors. Promotion precedes JSON serialization.
- Raw local timestamp fields are serialized without normalizing nonexistent wall-clock times through the
  host's daylight-saving rules. Local values already decoded through JDBC `Timestamp` by correlation,
  materialization, `CAST`, or arithmetic can still be shifted before reaching JSON; this is tracked in
  [#446](https://github.com/Alipsa/JParq/issues/446).
- Struct fields use their declared Avro logical types, including numeric decimals and date/timestamp strings. This
  includes maps nested within struct fields. Top-level map columns and maps inside stored arrays decode their values
  with the declared Avro logical types as well ([#313](https://github.com/Alipsa/JParq/issues/313)). Like top-level
  columns and stored array elements, decoded binary values render as text unless `jparq.binary` prefers binary output,
  while struct fields expose raw values as base64; TIME values decode through JDBC `Time` with millisecond precision,
  so sub-millisecond digits are truncated ([#521](https://github.com/Alipsa/JParq/issues/521)).
- Raw `BYTES` fields within structs become base64 strings. Top-level columns and stored array elements pass through
  JDBC coercion first, so `BYTES` may become UTF-8 text unless `jparq.binary` prefers binary values. For example,
  the bytes of `hello` render as `"hello"` in a column or stored array and as `"aGVsbG8="` in a struct field.
- Non-finite floating-point values keep their string representations, such as `"NaN"`.

---

## Name resolution

### Identifiers and case

- Function names and unquoted identifiers are case-insensitive. Quoted identifiers and string literal contents keep
  their case.
- Quoted lowercase column references resolve to unquoted lowercase columns:
  `SELECT "id" + 0 FROM optimized WHERE "id" = 1`. This also applies to `GROUP BY`, derived tables, CTEs, `VALUES`
  inputs, and computed join expressions with qualified duplicate column names.
- Unquoted references resolve explicitly quoted lowercase materialized aliases, mirroring the reverse direction:
  `SELECT x FROM (SELECT 1 AS "x") t`. This also applies to CTEs, `VALUES` inputs, joins, grouped queries, and
  `ORDER BY` references to quoted lowercase `SELECT` aliases such as `SELECT id AS "k" FROM optimized ORDER BY k`.
- Declaring the same lowercase output name in both quoting forms (`AS x` and `AS "x"`) makes references to that
  name ambiguous; they raise SQLState `42702` unless both denote the same expression.
- Quoted mixed-case names require an exact case match.
- Lowercase CTE names can be declared or referenced with quotes, including in correlated subqueries:
  `WITH "c" AS (SELECT 1 AS x) SELECT x FROM c`.
- Equivalent CTE names such as `c` and `"c"` in the same `WITH` list are rejected with SQLState `42000`. A nested
  `WITH` shadows an outer declaration in either form, including in scalar subqueries and later CTE declarations in
  that nested scope.
- Doubled quotes in quoted identifiers are decoded: `"a""b"` has the label `a"b`.
- Table name case sensitivity is controlled by the `caseSensitive` connection option.

### Column labels and ambiguity

- Quoted column aliases keep their case and appear in JDBC column labels without the surrounding quotes. Derived
  tables and CTEs preserve these labels, including spaces.
- Unaliased expressions are labeled with their SQL text, including quoted operands such as `"id" + 1`. Derived
  tables and CTEs preserve these labels too (for example `id + 1`). Internal Avro names do not restrict SQL output
  labels, and generated internal names are not SQL column aliases.
- Ambiguous references to duplicate output names in projections, predicates, and `ORDER BY` raise an exception with
  SQLState `42702` naming the column, even for empty inputs. Qualify join columns with a table alias to resolve
  them; duplicate outputs remain available by position through `SELECT *` and positional `ORDER BY`.
- `ORDER BY` can use a repeated `SELECT` label when every occurrence denotes the same expression. Different
  expressions with the same label are ambiguous, including columns contributed by qualified wildcards.
- Column equivalence uses the bound input field, so an unqualified reference and its qualified form can share a
  label.
- Unused duplicate output labels do not prevent ordering by another column.

### Table aliases and qualifiers

- A table alias hides the original table or CTE name everywhere: `SELECT` (including `alias.*`), `WHERE`,
  `GROUP BY`, `HAVING`, `ORDER BY`, `DISTINCT ON`, `WINDOW`, `QUALIFY`, `ON` conditions, and correlated subqueries.
  After `FROM employees e`, write `e.id`.
- Quoted table aliases such as `"My T"` are supported, including at derived table and CTE boundaries. Quoted aliases
  containing dots remain single identifiers, such as `"a.b".id` after `FROM employees "a.b"`.
- Schema prefixes are checked against unaliased inputs: `acme.employees.id` is valid after `FROM acme.employees`,
  while `nosuch.employees.id` and schema prefixes on aliases are rejected.
- Unknown or hidden relation qualifiers raise `SQLSyntaxErrorException` with SQLState `42000`, even when the input is
  empty or predicates are pushed down.
- Qualifiers in nested queries are validated during preparation against local and enclosing inputs, even when the
  outer query returns no rows or a scalar subquery result is never read.

### Column validation in derived tables and CTEs

- Column references are validated against the visible output names, even for empty inputs.
- Unknown names, and columns replaced by a column alias list, raise `SQLSyntaxErrorException` with SQLState `42000`
  naming the missing column. Generated internal Avro names are not visible SQL columns.
- Non-parameterized single-input queries are validated during preparation; joins are validated when their inputs are
  built during execution.

### Column alias lists

Column alias lists rename outputs by position:

```sql
SELECT x.a, x.b FROM (SELECT id, id + 1 FROM optimized) x(a, b);  -- derived table
SELECT * FROM c AS x(a, b);                                         -- CTE reference
SELECT * FROM (c) x(a, b);                                          -- parenthesized CTE reference
SELECT a FROM employees e(a, b, c);                                 -- Parquet table
```

- Derived table lists cover every output, including computed columns and expanded wildcards, and also work in joins
  and `LATERAL` inputs.
- CTE reference lists work with wildcard output, grouping, recursive CTEs, joins, and nested queries.
- On a Parquet table, `employees e(a, b, c)` exposes `id, first_name, last_name` as `a, b, c` and hides the
  original names, in plain queries and joins.
- The alias count must equal the output (or table) column count, including for empty results. Mismatches raise
  `SQLSyntaxErrorException` with SQLState `42000`.
- Alias lists on `information_schema.tables` and `information_schema.columns` are rejected; wrap them in a derived
  table or CTE to rename their columns.

---

## Subqueries

### Scope

- Unqualified column names resolve in the subquery's inner scope first, then in the outer row or grouping context
  if no inner input has a matching column. This also applies to correlations in `HAVING`.
- Virtual `information_schema` tables use their fixed schemas for name binding.
- If an inner input's columns cannot be determined, unqualified names stay inner; use an explicit qualifier for
  outer references.
- `WITH` declarations inside subqueries, including derived tables, have local scope and override physical tables or
  inherited CTEs with the same name.

### Scalar subqueries

- A scalar subquery must return exactly one column and at most one row. An empty one-column result is NULL.
- Column counts are checked before any row is read in the scalar positions of a query plan, including select lists,
  comparison operands, `CASE` branches, arithmetic, function arguments, `BETWEEN`, join `ON` conditions, `HAVING`,
  and `ORDER BY`, so predicate pushdown, empty grouping, or an empty projection cannot skip the check. Violations
  raise `SQLSyntaxErrorException` with SQLState `42000`, even when the subquery result is empty.
- `ARRAY(<table subquery>)` requires degree one as well (6.38 SR 3a) and reports the same `42000` classification
  when the degree is known; an unresolvable wildcard degree defers to the runtime check.
- A subquery opposite a row value — a parenthesized column list or an explicit `ROW(...)` constructor — is a row
  subquery. Both sides must have equal degrees; every field participates in the comparison. More than one row
  raises `21000`, while an empty row subquery supplies a row of NULL fields (7.15 GR 2). Parentheses around the
  subquery itself, as in `((SELECT a, b))`, do not change this.
- Statements with `?` parameters, set operations, and correlated `LATERAL` bodies validate when the statement is
  executed rather than when it is prepared; both moments precede reading any row. Subqueries inside named `WINDOW`
  definitions are not validated (#638).
- Row-count violations remain runtime checks raised while the query executes.

### Predicate subqueries

- Single-value `IN`/`NOT IN` and `ANY`/`SOME`/`ALL` subqueries require exactly one column, even for empty results.
  Extra columns raise `SQLSyntaxErrorException` with SQLState `42000` in `WHERE` and `HAVING`.
- Column counts are validated during planning, before predicate pushdown or empty grouping can skip evaluation.
- Row-value `IN`/`NOT IN` and `ANY`/`SOME`/`ALL` compare every corresponding field. The right operand of `IN` must
  be a table subquery or a parenthesized value list; any other operand raises `42000` (8.4). The row degree must
  match each list candidate, the subquery's declared column count, or an array operand's element degree, including
  empty results; mismatches raise `42000`. A degree-one row quantifies over an `ANY`/`SOME`/`ALL` array operand
  like a scalar, and a NULL array yields UNKNOWN. Equality is false if any field is unequal, true if all fields
  are equal, and otherwise UNKNOWN. Ordering is lexicographic. ANY over an empty table or array is false and ALL
  is true, including for NULL predicands (8.2 SR 1, GR 1b(i); 8.4 SR 5; 8.9 SR 1, GR 2).
- Row-value `IS NULL` requires every field to be NULL, and `IS NOT NULL` requires every field to be non-NULL.
  A partially NULL row satisfies neither predicate (8.8 GR 2b).
- These predicates allow multiple rows. `EXISTS` allows multiple columns.
- `EXISTS` and `NOT EXISTS` test row existence, including in correlated subqueries, `HAVING` predicates, and set
  operations.
- `IN`, `EXISTS`, `ANY`, `SOME`, and `ALL` keep set semantics and SQL three-valued logic inside `CASE` and other
  scalar expressions in `SELECT`, `HAVING`, and `ORDER BY`.

### Quantified comparisons

`ANY`, `SOME`, and `ALL` work over subqueries and arrays, such as `cyl = ANY(ARRAY[4, 6])`, in `WHERE` and `HAVING`
(including aggregate values and correlated grouping columns).

- `SOME` is a synonym for `ANY`.
- Empty inputs yield FALSE for `ANY`/`SOME` and TRUE for `ALL`.
- NULL arrays, and undecided comparisons involving NULL elements, yield UNKNOWN.
- Candidates must be scalar; array, map, and struct candidates from arrays or subqueries raise an error.
- Array column values decode scalar element logical types, including dates, decimals, and timestamps, before
  comparison or correlation binding.

### Correlated subqueries

- Within one outer execution, parsed query shapes and validated source schemas are reused. Outer values are bound
  with their Java types and NULL values intact, and each evaluation reads fresh results.
- Simple physical-table subqueries also reuse their prepared plans; derived tables, joins, and CTEs rebuild
  row-dependent materializations.
- Eligible correlated predicates are rebuilt from the current bindings for predicate pushdown on every evaluation;
  the Java residual filter still checks the current outer values.
- Caches are local to the owning execution. Uncorrelated subqueries reuse their results.
- Direct correlated scalar subqueries used as aggregate arguments have a binding limitation
  ([#307](https://github.com/Alipsa/JParq/issues/307)).

---

## Grouping and aggregation

### Expressions in grouped queries

- Aggregate results can be operands of arithmetic and scalar functions in `SELECT`, `HAVING`, and `ORDER BY`, with
  or without `GROUP BY`. For example, `SUM(cyl) * 2`, `COALESCE(MAX(cyl), 0)`, and `ROUND(AVG(mpg), 1)` are
  evaluated once per group. This includes aggregates inside `SUBSTRING(... FROM ... FOR ...)`,
  `POSITION(... IN ...)`, and `TRIM(... FROM ...)`.
- `ORDER BY` and `HAVING` may use aggregates that are not in `SELECT`.
- Scalar expressions outside aggregates may use grouping expressions and constants, evaluated with each group's
  keys, including NULL keys and keys suppressed by grouping sets. For example,
  `SELECT cyl, ABS(cyl) FROM mtcars GROUP BY cyl`.
- Grouping keys used by `HAVING` need not appear in `SELECT`:
  `SELECT cyl FROM mtcars GROUP BY cyl HAVING NULLIF(cyl, 4) IS NOT NULL`.
- Grouped `IS [NOT] DISTINCT FROM` predicates bind grouping columns, aggregates, and subqueries with their NULL
  semantics intact.
- Grouped arithmetic follows the same numeric and temporal rules as row expressions.
- Ungrouped column references in `SELECT`, `HAVING`, and `ORDER BY` are rejected with SQLState `42803`,
  even for empty inputs.
- Unknown functions in grouped `SELECT` and `HAVING` raise `SQLSyntaxErrorException` with SQLState `42000` when
  evaluated.
- `SUM` over `REAL` or `DOUBLE` inputs reports JDBC `DOUBLE` metadata and returns `Double`. `SUM` and `AVG` carry
  the `NaN` and the infinities of their operands through as IEEE results, the way double arithmetic does. A sum of
  finite values that is not finite raises `SQLDataException` with SQLState `22003`.

### DISTINCT aggregate operands

Ordinary `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, and `STRING_AGG` accept `DISTINCT` before the value expression.
For example, `COUNT(DISTINCT cyl)` counts unique non-NULL cylinder values, and `SUM(DISTINCT cyl)` sums each
unique non-NULL value once. Duplicate elimination applies to the evaluated expression independently for each
aggregate and group, including grouping sets. NULL operands are ignored; empty inputs return zero for `COUNT`
and NULL for the other aggregates. Omitting the modifier or using `ALL` includes duplicate values.
`COUNT(DISTINCT *)` is invalid and raises SQLState `42000`; supply an expression instead.
For `STRING_AGG(DISTINCT expr, separator)`, uniqueness applies to the value expression. For both `ALL` and
`DISTINCT`, the separator must be a character string literal (including an empty string), NULL, or a parameter
bound to a character string or NULL. Other literals and expressions, including constant expressions such as
`CHR(10)`, `CAST(', ' AS VARCHAR)`, and `', ' || ''`, are rejected with SQLState `42000` during preparation
(or execution after parameter binding). NULL means no separator.
`ORDER BY` inside ordinary aggregate calls is rejected with SQLState `42000` until ordered aggregation is supported
([#682](https://github.com/Alipsa/JParq/issues/682)). `UNIQUE` modifiers are rejected with SQLState `42000`; use `DISTINCT`.
Star arguments for ordinary and window aggregates other than `COUNT` are rejected during preparation with
SQLState `42000`.
Window aggregates with `OVER` retain their existing restrictions on `DISTINCT`.

### DISTINCT and row limits on grouped results

- Grouped and global aggregate queries apply `DISTINCT` to their projected result tuples, and apply `OFFSET`,
  `LIMIT`, and `FETCH` row limits — including `WITH TIES` and `PERCENT` — after grouping, `HAVING`, and ordering.
- Value-inferred decimal bounds and interval declarations use the full aggregate result after `DISTINCT` and before
  row limits, so metadata is consistent across pages. After inference, the result set keeps only the requested rows.

### HAVING

- `HAVING` filters groups before select-list scalar subqueries run. A subquery alias referenced by `HAVING` is
  evaluated on demand and reused for that group's output.
- `AND`/`OR` operands are evaluated left to right: `AND` stops after FALSE, and `OR` stops after TRUE. Skipped
  operands are not evaluated, so their errors are suppressed; reordering conditions can expose an error.
- Quantified comparisons use SQL three-valued logic; see [quantified comparisons](#quantified-comparisons).

### Subqueries in grouped queries

- Scalar subqueries in grouped `SELECT` lists can reference outer grouping columns, including grouping columns not
  in the output. Each subquery uses the current group's values; NULL grouping keys and keys suppressed by grouping
  sets bind as NULL. Inner names take precedence over outer names.
- References to ungrouped outer columns are rejected with SQLState `42803` in `SELECT`, `HAVING`, and `ORDER BY`,
  before reading groups and even when the outer input is empty.
- Grouped `ORDER BY` supports scalar subqueries and evaluates sort keys once per group.
- Only surviving groups contribute to inferred scalar result types. `COUNT` subqueries keep `BIGINT` metadata when
  no groups survive; other unknown scalar types depend on the returned values.

### Aggregate FILTER clause

Aggregate `FILTER (WHERE ...)` clauses are not supported yet ([#438](https://github.com/Alipsa/JParq/issues/438)).
They raise `SQLSyntaxErrorException` with SQLState `42000` during preparation, including when combined with `OVER`.
Workarounds: use a `WHERE` clause when all aggregates share one filter, or conditional arguments such as
`COUNT(CASE WHEN cyl IN (4, 6) THEN 1 END)`.

### Non-standard extensions: SELECT aliases in HAVING and GROUP BY

**HAVING** accepts unqualified `SELECT` aliases:

```sql
SELECT SUM(mpg) AS mpg FROM mtcars m GROUP BY cyl HAVING mpg > 200  -- filters on the aggregate alias
```

A qualified name such as `m.mpg` refers to the input column and must satisfy the grouping rules, so `HAVING m.mpg >
200` raises SQLState `42803`. In standard SQL, repeat the aggregate: `HAVING SUM(mpg) > 200`.

**GROUP BY** accepts unqualified `SELECT` aliases:

```sql
SELECT d.department AS dep, COUNT(*)
FROM employee_department ed JOIN departments d ON ed.department = d.id
GROUP BY dep
```

Unlike in `HAVING`, `GROUP BY` names refer to input columns in standard SQL. When a name matches both an input
column and a select-list alias, **the input column wins**; the alias applies only when no input column has that
name.

- Column matching honors quoted names, including the quoted-lowercase fallback, so the rule also holds for derived
  tables and CTEs whose internal field names differ from their SQL names.
- Aliases of aggregate expressions cannot be grouping expressions.
- A name shared by more than one select-list alias with different expressions is ambiguous (SQLState `42702`).

---

## CTEs, derived tables, LATERAL, and UNNEST

### Recursive CTEs

A CTE's own name is in scope inside its body only when the WITH clause is declared `WITH RECURSIVE`. Without the
keyword, a same-named reference inside a nested CTE body resolves to the enclosing declaration:

```sql
WITH c AS (SELECT 1 AS x)
SELECT x FROM (WITH c AS (SELECT x + 1 AS x FROM c) SELECT x FROM c) t  -- returns 2
```

A CTE body that references its own name without the keyword and without an enclosing CTE or table of that name is
rejected with an error stating that self-reference requires `WITH RECURSIVE` (SQLState `42000`). In particular,
writing a recursive query with plain `WITH` is an error; earlier versions iterated it anyway.

A nested WITH declaration shadows an enclosing CTE in its query body and in later items of the same clause;
WITH RECURSIVE makes that shadowing apply to all item bodies. Shadowed references do not cause the enclosing
CTE to iterate. Recursive references inside expression subqueries (scalar, EXISTS, IN, ANY, SOME, or ALL) are
rejected with SQLState `42000`.

Recursive CTEs keep the anchor's numeric types, decimal precision, and scale; recursive schemas are not widened
across iterations. Recursive values that need fractional truncation or decimal rounding, or that exceed integer
ranges or decimal precision, fail with `SQLException` (SQLState `22003`).

For example, an integer anchor cannot accept a recursive step of `0.5`. A decimal literal infers its precision from
its value, so an anchor of `0.5` becomes `DECIMAL(1,1)` and cannot grow to `1.5`. Use an explicit cast to reserve
precision and scale:

```sql
WITH RECURSIVE r(n) AS (
  SELECT CAST(0.5 AS DECIMAL(10,1))
  UNION ALL SELECT n + 1 FROM r WHERE n < 29.5
)
SELECT n FROM r ORDER BY n
```

### Result types through CTEs and derived tables

- Known column types are kept, including for empty results.
- Computed values with unknown types, including dates and window results, are typed from the returned values through
  CTEs and non-`LATERAL` derived tables, including in joins. Inferred metadata therefore depends on which rows
  survive filtering: empty or all-NULL unknown-type columns use `VARCHAR`, and mixed types may also resolve to
  `VARCHAR`.
- For inferred columns, `getObject()` returns the matching Java type, such as `java.sql.Date`, `Long`, or
  `BigDecimal`.

### LATERAL

- `LATERAL` derived tables bind outer values with their Java types intact. For example,
  `FROM arr a CROSS JOIN LATERAL (SELECT u.t FROM UNNEST(a.dates) AS u(t)) x` expands the current row's array.
- `LATERAL` derived tables retain the decimal declaration of arithmetic and window expressions with known
  bounds, including when the initial NULL correlation probe produces no value. Unbounded-decimal results
  (division, `ROUND`, `CEIL`, `FLOOR`, `TRUNC`, and `MOD`) and `ARRAY` expressions still expose
  `VARCHAR` ([#475](https://github.com/Alipsa/JParq/issues/475),
  [#480](https://github.com/Alipsa/JParq/issues/480)).

### UNNEST

- NULL and empty arrays produce no rows; `LEFT JOIN LATERAL` keeps their outer rows with NULL inner columns.
- Standalone `UNNEST(NULL)` returns no rows and uses `VARCHAR` metadata because its element type is unknown.
- When the argument is a direct outer column reference, declared date and nested-array element types are preserved,
  including metadata when the outer input is empty.
- Declared element types are also propagated through `ARRAY` constructors, `COALESCE`, `NULLIF` (using its first
  argument's type), `CASE`, arithmetic, and sign expressions, including for empty outer inputs. Other function
  wrappers can still lose their type ([#424](https://github.com/Alipsa/JParq/issues/424)).
- Arguments can contain scalar subqueries, such as
  `UNNEST(ARRAY[(SELECT COUNT(*) FROM mtcars WHERE cyl = 4)]) AS t(x)`.
- Joined `UNNEST` expressions can reference preceding inputs, including through correlated scalar subqueries, with
  implicit or explicit `LATERAL`. Subqueries use the enclosing CTEs and current parameter bindings; unqualified outer
  names must resolve uniquely.
- Column arguments honor quoted lowercase names such as `UNNEST("n"."a")`, including references into parenthesized
  join groups. Lowercase relation aliases can be declared or referenced with or without quotes.
- Quoted mixed-case aliases require an exact match. Quoted mixed-case physical Parquet columns still fail to bind
  ([#479](https://github.com/Alipsa/JParq/issues/479)).
- References to equivalent relation qualifiers that identify conflicting inputs raise SQLState `42702` in flat and
  grouped joins. Statement-wide rejection of equivalent correlation names is tracked in
  [#482](https://github.com/Alipsa/JParq/issues/482).
- Independent joined `UNNEST` arguments are evaluated once per execution and support `RIGHT` and `FULL` joins. A
  `RIGHT` or `FULL JOIN UNNEST` argument cannot reference its preceding join inputs.
- `COUNT(*)` and ordinality-only queries over `UNNEST` do not convert interval elements to text.

| Error | SQLState |
| --- | --- |
| Scalar subquery returns several rows | `21000` |
| Invalid scalar subquery column count, or wrong alias count | `42000` |
| Unknown column | `42000` |
| Ambiguous column or conflicting equivalent qualifier | `42702` |
| `RIGHT`/`FULL JOIN UNNEST` references a preceding input | `42000` |

---

## Set operations

- Trailing `LIMIT`, `OFFSET`, and `FETCH` apply to the combined result, with or without `ORDER BY`.
  A set-level `FETCH ... WITH TIES` requires `ORDER BY` (7.13 SR 32) and is rejected with SQLState
  `42000` without one. Parenthesized branches keep their own row bounds.
- Values are converted to the common type before set comparison. Metadata reports the common type and decimal
  bounds, including for empty results.

### Numeric branch types

| Branches | Result |
| --- | --- |
| `INTEGER` and `BIGINT` | `BIGINT` |
| `REAL` and `REAL` | `REAL` (`Float` values) |
| Other approximate combinations | `DOUBLE` |
| `DECIMAL` and exact numeric | `DECIMAL` with the largest integer digit count and scale |
| Numeric and non-numeric | Incompatible |

Integer literals currently use `BIGINT`.

### NULL and declared types

- At the top level, an untyped NULL branch adopts the other branch's type.
- Untyped NULL projections report `OTHER` metadata in plain `SELECT`s, grouped results, set operations, CTEs, and
  derived tables. Their internal schemas stay untyped through CTEs and derived tables (including empty results), so
  an enclosing set operation can adopt a numeric or non-numeric branch's type.
- String literals (including national `N'...'`), `DATE`/`TIME`/`TIMESTAMP` literals, character casts, `DATE` casts,
  and `TIME`/`TIMESTAMP WITHOUT TIME ZONE` casts report their declared JDBC types even for empty or all-NULL
  results.
- Declared LOB and binary casts stay typed for set compatibility, even for all-NULL or empty results; incompatible
  numeric, character, binary, or datetime families raise SQLState `42000`. These declared `CAST` NULLs are distinct
  from untyped NULL projections.
- Compatible `CHAR` and `VARCHAR` branches produce `VARCHAR`.
- Compatible local and offset times or timestamps are promoted to the corresponding `WITH TIME ZONE` type using the
  session offset. This also applies to `VALUES`.

Set-operation branch declaration checks and cross-branch type compatibility run during execution, including for
empty inputs ([#464](https://github.com/Alipsa/JParq/issues/464)).

---

## Data types

### Numeric arithmetic

JDBC types for arithmetic are derived before rows are read, including through derived tables and CTEs.

| Operands | Result |
| --- | --- |
| Whole numbers with `+`, `-`, `*`, `%`, unary sign | `BIGINT` (`Long`); overflow raises `22003` |
| `REAL` or `DOUBLE` | `DOUBLE` (`Double`), using double arithmetic; finite operands whose result is not finite raise `22003` |
| Exact decimals | `DECIMAL` (`BigDecimal`); declared bounds reserve carry and product digits |
| Non-approximate division | Exact quotients report the implementation-defined policy bounds of their operand declarations and are computed at the declared scale, so `7 / 2` returns `3.5000`; quotients with an unbounded or undeclared decimal operand use `MathContext.DECIMAL64` ([#467](https://github.com/Alipsa/JParq/issues/467)) |
| NULL operand | NULL |
| Division or remainder by zero | NULL |

- Integer literals that fit `INTEGER` return `Integer`; larger literals use `Long` or exact decimals. Decimal
  literals such as `1.5` are exact numeric literals (ISO/IEC 9075-2 5.3 SR 22); only a mantissa with an exponent,
  such as `3.5e0`, is an approximate numeric literal (SR 23), and its approximateness propagates through wrapping
  expressions such as `(3.5e0 + 0)` and `COALESCE(3.5e0, 1)`. Per 5.3 SR 23 the value of an approximate numeric
  literal must lie within the representable approximate range, and NOTE 111 makes an overflow beyond that range
  the literal's only syntax error, so `1e999999999` is rejected with `42000` at prepare time, independent of
  rows. Underflow is not a syntax error: the literal keeps the rounded zero value (5.3 GR 5), so `1e-400` returns
  `0.0` as `DOUBLE`, and a signed zero such as `-0e0` keeps positive zero so grouping, `DISTINCT`, and `UNION` do
  not split on the sign of a zero that compares equal; zero and in-range values stay valid approximate values
  (#607).
- Unary signs do not change a whole-number literal's declared integer family: `-7` and `+7` return `Integer` as
  `INTEGER` like `7`, and a literal beyond `INTEGER`, such as `-2147483648`, still uses `BIGINT`/`Long`. Columns
  and other non-literal operands keep the `BIGINT` promotion (`-cyl` returns `Long`), and a nested sign such as
  `-(-7)` is ordinary arithmetic promotion (#382).
- Whole-number grouping and `DISTINCT` keys compare equal across these Java representations.
- JDBC precision is 10 for `INTEGER` and 19 for `BIGINT`; literal-specific digit bounds are kept internally for
  decimal arithmetic.
- Exact division reports the implementation-defined bounds of ISO/IEC 9075-2 6.27 SR 1d: the quotient scale is the
  left operand's scale plus the greater of four fractional digits and the divisor's digit count plus one, and the
  precision reserves the left operand's integer digits plus the right operand's scale, so
  `SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)` reports `DECIMAL(49,21)` and `CAST(mpg AS DECIMAL(10,1)) / 3` reports
  `DECIMAL(14,5)`, with or without rows, including HAVING-eliminated
  groups and materialization through CTEs, derived tables, and set operations
  ([#381](https://github.com/Alipsa/JParq/issues/381),
  [#382](https://github.com/Alipsa/JParq/issues/382)). The divisor's digit count is its declared precision, and a
  whole-number type counts its normalized JDBC capacity — `INTEGER` 10 digits, `BIGINT` 19 digits — because columns,
  casts, expressions, and whole-number literals all carry that capacity as their declaration. The divisor term keeps
  a small ratio's significant digits: `2 / 30000` is `0.000067` as `DECIMAL(16,6)`, `cyl / 1000000000 > 0` keeps
  every row, and integer averages such as `SUM(n) / COUNT(*)` report `DECIMAL(39,20)`. The digit count plus one
  reserves enough fractional digits that every nonzero quotient of the declared bounds keeps at least one
  significant digit at the declared scale, so an in-range quotient never rounds to zero. The bounds remain
  implementation-defined, so a single-digit divisor keeps the plain four-digit increment and its quotients round at
  that scale: `1 / 3` returns `0.3333`, and per-row rounding accumulates in aggregates, so `SUM(cyl / 7)` grouped by
  `gear` returns `16.0004` where the exact sum is `16`. The reserved scale is capped at the engine's 1000 exact
  digits, so a chained division keeps its intermediates inside that bound instead of raising its overflow for a
  value that lost no leading digit. The policy applies at any expression depth — as a whole
  projection, a `HAVING` or `ORDER BY` operand, a window or scalar-subquery operand, or nested inside a wider
  expression — because the declared type of a division depends on its operands, not on its position.
  Per 6.27 general rule 5 b the quotient value is computed at those bounds: the division is performed directly to
  the declared scale with half-up rounding, and a quotient that would lose leading significant digits raises
  `22003` instead of silently dropping them. A quotient with an unbounded decimal operand keeps the previous
  inference (#467). A division with an approximate numeric literal — a mantissa with an exponent such
  as `3.5e0` (5.3 SR 23) — on either side produces an approximate numeric (`DOUBLE`) result because the literal
  is typed as an approximate numeric value (#607), seen through wrapping expressions such as `(3.5e0 + 0)`,
  `COALESCE(3.5e0, 1)`, or `CASE` branches; a decimal-point literal such as `2.5` is exact (SR 22) and keeps the
  exact quotient policy, so
  `cyl / 2.5` returns `2.4000` as `DECIMAL(15,4)`. A division inside a `VALUES`
  row constructor keeps the constructor's value-based column inference, so the declared quotient bounds do not
  survive that channel (#559).
- Exact decimal arithmetic is bounded at 1000 exact digits (integer plus fractional digits) per operand
  ([#362](https://github.com/Alipsa/JParq/issues/362)), so a single extreme operand cannot rescale into multi-second,
  very large work. The bound covers:
  - Operations: binary arithmetic, `SUM`/`AVG` in window and non-window forms, `MOD`, `ROUND`, `TRUNC`, `ABS`,
    `CEIL`, and `FLOOR`.
  - Rounding scales: numeric operands (#664: `BOOLEAN` is not a numeric operand) that are finite whole numbers within
    the bound; each scale is checked and converted in one parse on the unnarrowed argument, and a fractional scale is
    rejected as an invalid parameter value (`22023`) rather than an overflow.
  - Errors: operands beyond the bound and non-finite or out-of-bound scales raise `SQLDataException` with SQLState
    `22003`; binary arithmetic additionally classifies any remaining `BigDecimal` failure as `22003`.
  - Zeros: a zero counts as one digit of magnitude, and a zero whose exponent exceeds the bound is replaced with
    plain zero so its exponent cannot expand results.
  - Compaction: trailing zeros carry no exact digits, so an operand beyond the bound that fits once its trailing
    zeros are stripped is compacted to its significant digits instead of rejected; a quotient padded to the
    declared scale 1000 counts 1004 digits, but the scale-aligned step accepts the compacted value (#382).
  The bound is conservative about representations rather than per-operation cost, so cheap operations on expanded
  operands such as `'1e1500' * 2` are rejected as well. An extreme exponent without quotes is an approximate
  numeric literal, and its overflow is a syntax error rejected at prepare time (5.3 SR 23, NOTE 111, #607) rather
  than a decimal-bound failure. Because the bound is per operand, an intermediate result can exceed 1000 digits
  and then fail as the next operand: `'1e999' + '1e-1000'` returns a value beyond the bound, and adding `1` to it
  raises `22003`. Declared type precisions are not bounded yet, so `CAST(1 AS DECIMAL(1500,1200))` is a valid type
  whose values cannot join arithmetic; the maximum the engine applies should equal the maximum `getTypeInfo`
  advertises for `DECIMAL`, and reconciling the two is tracked in [#775](https://github.com/Alipsa/JParq/issues/775).
- Unary signs and binary arithmetic accept numeric text and trim surrounding whitespace, as numeric `CAST` does.
  Invalid or non-finite text raises `SQLDataException` with SQLState `22018`. Text outside the `DOUBLE` range raises
  `22003` when converted for floating-point arithmetic. Unsupported operand types for unary signs and binary
  arithmetic raise `42000`; `BOOLEAN` operands are rejected rather than coerced, so convert them with `CAST` first.
  Non-window aggregates `SUM` and `AVG` apply the same operand rules to their arguments; window forms follow a
  separate path ([#666](https://github.com/Alipsa/JParq/issues/666)). `SUM` and `AVG` over `INTERVAL` arguments
  fold and divide intervals and return an interval
  ([#365](https://github.com/Alipsa/JParq/issues/365)); mixing `INTERVAL` with other operand types within one
  aggregate raises `42000`, and a final result that overflows the interval range raises `22003`.
  Window `SUM`/`AVG` over `INTERVAL` still raises `SQLFeatureNotSupportedException` with SQLState `0A000`
  ([#676](https://github.com/Alipsa/JParq/issues/676)).

### Numeric casts

- `DECIMAL(p,s)`, `NUMERIC(p,s)`, and `NUMBER(p,s)` round to the declared scale with `HALF_UP`, then reject
  precision overflow with SQLState `22003`.
  - Omitting the scale while specifying precision means scale zero.
  - Bounds must satisfy `1 <= p` and `0 <= s <= p`. Invalid declarations fail during preparation with SQLState
    `42000`, including for NULL inputs and empty results.
  - Casts without precision keep the decimal value and can report unknown precision until materialization infers
    it.
- Integer casts truncate fractions toward zero before checking the target range.
- Integer range overflow and floating-point overflow to infinity raise `SQLDataException` with SQLState `22003`.
  Floating-point rounding and underflow to zero follow Java conversion behavior.
- Non-finite text such as `'Infinity'`, `'-Infinity'`, and `'NaN'`, and invalid numeric text, raise
  `SQLDataException` with SQLState `22018`.
- `FLOAT`, including `FLOAT(p)` for any precision such as `FLOAT(53)`, is always single precision (Java `Float`,
  JDBC `REAL`). Use `DOUBLE`, `DOUBLE PRECISION`, or `FLOAT8` for double precision; for example, cast `1e300` to
  `DOUBLE`, not `FLOAT(53)`.

### Floating-point values

Floating-point values use one ordering everywhere, with and without predicate pushdown, matching PostgreSQL and
DuckDB:

`-Infinity` < every finite value < `+Infinity` < `NaN`, where `NaN = NaN` and `-0.0 = 0.0`.

Comparisons with `NaN` and infinities are therefore TRUE or FALSE rather than UNKNOWN, and `ORDER BY`, `MIN`, and
`MAX` place `NaN` last. Arithmetic whose operands are non-finite follows IEEE 754: for example, `Infinity * 0` and
`NaN + 1` return `NaN`. Non-window `SUM` and `AVG` carry `NaN` and the infinities through the same way. Arithmetic
on finite operands that produces a non-finite result raises `SQLDataException`
with SQLState `22003`, like `BIGINT` overflow and floating-point `CAST` overflow.
`DISTINCT` and `GROUP BY` currently keep `-0.0` and `0.0` apart
([#477](https://github.com/Alipsa/JParq/issues/477)).

### CASE

Numeric result branches built from literals, columns, numeric casts, arithmetic, aggregates, scalar subqueries,
`COALESCE`, `NULLIF`, `IFNULL`, and supported numeric scalar functions use a common type derived before rows are
read. Numeric scalar functions include mathematical functions and numeric character and datetime functions,
including `EXTRACT` (exact integers for fields other than `SECOND`, which has a decimal declaration).
`ROW_NUMBER`, `RANK`, `DENSE_RANK`, and `NTILE` return BIGINT; `PERCENT_RANK` and `CUME_DIST` return DOUBLE.
Navigation windows retain their operand's numeric declaration.
Untyped NULL branches do not constrain the result type; combining NULL with an unresolved branch leaves that
branch unresolved. Scalar subqueries use their independently scoped projection declarations, including
correlated, empty, and NULL results and projections over joined derived tables, VALUES, and LATERAL inputs.
Joined `USING` columns retain their merged declaration. VALUES declarations come from the row expressions and
are cached without evaluating their values. A declaration that cannot be resolved safely remains unknown rather
than using a physical table from a different scope. These declarations also apply to scalar-subquery arithmetic,
window arithmetic, and `COALESCE` outside CASE.

- Selected values use that type consistently for JDBC metadata and `getObject()`, including grouped aggregate
  branches.
- Decimal branches share a scale when their bounds are known; unbounded expressions keep value-specific scales.
- Decimal equality keys ignore scale for `DISTINCT`, `GROUP BY`, and window `PARTITION BY`.
- Unselected branches are not evaluated.

### Character and binary types

**Character casts**

- Casting numeric, datetime, or interval values to a character type raises `SQLDataException` with SQLState `22001`
  when the text does not fit the requested length.
- `CHAR`, `CHARACTER`, and `NCHAR` without a length mean length 1.
- Fixed-width character casts pad short results on the right with spaces to the requested character length.
- Boolean-to-character casts produce `TRUE` or `FALSE`; a target too short for the complete word raises
  SQLState `22018`. SQL NULL remains NULL, including a Boolean UNKNOWN value.
- Character-source casts keep their truncation behavior.
- The standard `NATIONAL CHARACTER`, `NATIONAL CHAR`, and `NATIONAL CHARACTER VARYING` spellings behave like
  `NCHAR`/`NVARCHAR`.

**Character comparisons**

The default character collation uses PAD SPACE: shorter operands are compared as if extended with U+0020 spaces.
Trailing spaces therefore do not distinguish character equality, joins, DISTINCT, set operations, GROUP BY, or
window partitions. Recursive UNION uses the same keys to remove duplicates and decide when iteration stops;
UNION ALL retains duplicate rows. This applies to both fixed-width and varying-width character values. Only
U+0020 is padding; tabs and nonbreaking spaces remain significant. Returned values retain their spaces, and LIKE
matches the actual characters without padding either operand.

**Binary values**

- Hex literals (`X'41'`, `0x41`) and JDBC `setBytes`/`setObject(ByteBuffer)` parameters return `byte[]`. Hex
  digits must come in pairs; `X''` is an empty byte array. `ByteBuffer` parameters use the remaining bytes without
  changing the buffer's position or limit.
- Binary casts and cast-style `CONVERT` return `byte[]` and keep `BINARY`, `VARBINARY`, or `BLOB` metadata through
  CTEs and derived tables, including all-NULL and empty results.
- Character/binary casts use UTF-8. Malformed UTF-8 raises SQLState `22021` instead of replacing bytes.
- `BLOB` lengths accept `K`/`M`/`G`/`T`/`P` multipliers using overflow-checked long bounds. Plain LOB lengths above
  `Integer.MAX_VALUE` hit a parser restriction ([#462](https://github.com/Alipsa/JParq/issues/462)).
- `||` concatenation preserves bytes. `OCTET_LENGTH` counts binary bytes.
- Binary arguments to `CHAR_LENGTH`, `LENGTH`, `UPPER`, `LOWER`, and `CONCAT`, binary/non-binary comparisons,
  invalid lengths, and known incompatible binary cast sources (including `INTERVAL`) raise `42000` during
  preparation in plain `SELECT`s. Preparation checks include `IN`, `BETWEEN`, quantified comparisons, mixed
  binary/character `LIKE`, simple `CASE`, and `NULLIF`, even for NULL and empty inputs. Operands of unknown type are
  validated at run time.
- Standard binary `SUBSTRING`, `POSITION`, `TRIM`, `OVERLAY`, and binary-pattern `LIKE` are not supported yet
  ([#461](https://github.com/Alipsa/JParq/issues/461)).
- Both `getBlob` overloads return detached BLOBs, or null for SQL NULL.

**Large objects**

- `CHARACTER LARGE OBJECT`, `NCLOB`, `NATIONAL CHARACTER LARGE OBJECT`, and `BINARY LARGE OBJECT` share the
  corresponding LOB compatibility checks.
- `CLOB`/`NCLOB` use interim character storage. Full character LOB metadata and LOB array elements are tracked in
  [#452](https://github.com/Alipsa/JParq/issues/452).

**Implicit conversion**

Implicit interval-to-text coercion is a type error (`SQLSyntaxErrorException`, SQLState `42000`), including in
comparisons with `VARCHAR` values, concatenation, `LIKE`, and string functions. Use an explicit cast when text is
intended, such as `CAST(end_ts - start_ts AS VARCHAR)`. NULL operands still produce NULL.

### Date and time

**Datetime value functions** (`CURRENT_TIMESTAMP`, `CURRENT_TIME`, `CURRENT_DATE`, `LOCALTIMESTAMP`, `LOCALTIME`)

- All share one snapshot per statement execution, including nested queries and lazy result reads. Each execution of
  a prepared statement takes a fresh snapshot.
- They keep their Java time types, fractional seconds, UTC offsets, and JDBC metadata through derived tables and
  CTEs, including empty results. `MIN`/`MAX` over these derived columns keep the temporal metadata.

**Parsing errors**

- Invalid `DATE`, `TIME`, and `TIMESTAMP` formats raise `SQLDataException` with SQLState `22007`.
- Out-of-range calendar and clock fields raise `22008`.
- These classifications and their causes are preserved through getters, `WHERE`/`HAVING` filters, and nested query
  evaluation. Errors can be deferred until iteration or value access.

**TIME values**

- `TIME` literals, parameters, and stored Avro `time-millis`/`time-micros` columns keep milliseconds in
  `java.sql.Time`. Digits below one millisecond are truncated, including in comparisons, sorting, grouping,
  `DISTINCT`, aggregates, and set operations; values that differ only below a millisecond compare equal.
- `TIME` conversions, including `CAST(timestamp AS TIME)` and JDBC `getTime()`, use the local date 1970-01-01, so
  equality, hashing, and ordering depend on clock time alone.
- `CAST(... AS TIME)`, JDBC `getTime()`, and `getObject(..., Time.class)` convert an `OffsetTime` and an
  `OffsetDateTime` at the same instant to the current SQL session displacement before their clock fields are read,
  as a cast to `TIME` without time zone requires, so equal instants produce equal values on every path;
  `LOCALTIME` and `LOCALTIMESTAMP` contribute their own clock fields.
- Milliseconds are kept where the target precision allows: `getTime()` and an explicit `CAST` precision keep them,
  while `CAST(... AS TIME)` without a precision truncates to whole seconds (see the `CAST` default below).
- Interval addition and subtraction keep milliseconds and wrap at midnight.
- Stored `TIME` columns report JDBC `TIME` metadata and return `java.sql.Time` from `getObject()` and `getTime()`.
- `CAST(t AS VARCHAR)` renders the source's declared precision: a stored `time-millis` value of 10:00:00.500 casts
  to `10:00:00.500`, `time-micros` to six digits, and a zero fraction pads to the declared precision
  (`10:00:00.000`), per ISO/IEC 9075-2 §6.13 GR 11 d. A `TIME(p) WITH TIME ZONE` value prints the same width
  followed by its offset, whether it reaches the cast directly or through a derived column, common table
  expression, conditional branch, aggregate, window expression, or set operation branch whose declaration
  carries the precision — a set operation's combined declaration keeps the widest branch precision, while
  a branch fixing no digit count, such as a stored descriptor column, leaves the combined text
  value-driven; a stored offset column or `CURRENT_TIME` keeps the shortest valid form. The combined
  declaration governs every branch value's text, so a `CURRENT_TIME` or `LOCALTIME` value combined
  with a precision-declaring branch renders the combined width instead of its native digits until
  the keywords themselves default to precision 0 (#537).
  JDBC `getString` keeps the shortest valid literal form (`10:00:00.5`) because JDBC does not define the text format.
- Stored `TIME` values outside the half-open range 00:00:00 to 24:00:00 raise `SQLDataException` with SQLState
  `22008`. Rows excluded by a pushed-down `TIME` predicate are pruned before decoding and are therefore not
  validated; see [predicate pushdown](parquet-and-hugging-face.md#predicate-pushdown).
- `CAST` defaults to six fractional seconds for `TIMESTAMP` and zero for `TIME`; an explicit precision overrides the
  default. Casts truncate excess fractional digits before arithmetic. TIME character text carries the declared
  precision digits, so a fixed target narrow enough to have fit the whole-seconds text, such as `CHAR(8)` of a
  `time-millis` column, can raise SQLState `22001`.

**Parameters**

JDBC date, time, and timestamp parameters, including their `java.time` equivalents, keep their JDBC types through
typed SQL literals. Timestamps keep nanoseconds. `LocalDateTime` timestamp parameters before year 1 are rejected
with SQLState `22008` because their era cannot round-trip through JDBC.

**Date arithmetic**

- `DATE - DATE` returns the signed number of days as `Long` (JDBC `BIGINT`), including through derived tables and
  CTEs: `DATE '2024-03-01' - DATE '2024-02-28'` returns `2`.
- Day counts cannot be compared with or added to `INTERVAL` values (SQLState `42000`). Compare against numbers
  instead: `d - DATE '2024-02-01' > 7`.
- Date and time offsets require an explicit `INTERVAL`: `DATE '2024-01-01' + INTERVAL '1 day'` works, while
  `DATE '2024-01-01' + 1` and other unsupported temporal arithmetic raise `SQLException` with SQLState `42000` when
  evaluated.
- `datetime ± INTERVAL` (and `INTERVAL + datetime`) reports the datetime operand's JDBC type and Java class before
  reading rows, including empty inputs, derived tables, and set operations. The internal fractional-second precision
  declaration is the wider of the datetime operand's and the interval's precisions (ISO/IEC 9075-2 §6.31 SR 5b); it
  is not yet exposed through JDBC `ResultSetMetaData.getScale()`, which returns `0` for timestamp and time columns
  ([#707](https://github.com/Alipsa/JParq/issues/707)). The interval may only use fields present in the datetime
  operand (§6.31 SR 5a): `DATE ± INTERVAL` with `HOUR`, `MINUTE`, or `SECOND`, or `TIME ± INTERVAL` with `YEAR`,
  `MONTH`, or `DAY`, raises `SQLSyntaxErrorException` with SQLState `42000`.
- Subtracting `TIME` from `DATE` or `TIMESTAMP`, or the reverse, raises `SQLSyntaxErrorException` with SQLState
  `42000`, including within predicates.
- Differences between `TIMESTAMP` values, between `TIME` values, or between mixed `DATE`/`TIMESTAMP` operands return
  intervals; an unqualified `TIME - TIME` difference uses the `HOUR TO SECOND` qualifier so it can be added back to a
  `TIME`; see below.
- `VALUES` rejects datetime inputs with incompatible fields.

### Intervals

**Literals**

- A separate unit: `INTERVAL '1' DAY`, for `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, and `SECOND`. `SECOND` accepts
  fractional values.
- A single string: `INTERVAL '1 day'`.
- `DAY TO SECOND`: `INTERVAL '1 02:03:04' DAY TO SECOND`. Fractional seconds are kept, and a leading sign applies to
  the whole interval. The day field must contain digits after the optional sign.
- Values may have an embedded sign or a unary sign (`-INTERVAL '1' DAY`).
- Qualifier precision such as `DAY(3)` and `SECOND(2,3)` is accepted. Fractional-second precision is kept, but
  leading-field precision limits are not enforced yet ([#474](https://github.com/Alipsa/JParq/issues/474)).

| Problem | SQLState |
| --- | --- |
| Invalid interval text, including unknown unit words in the single-string form (such as `lightyear`), and decimal, exponent, or repeated-sign day fields | `22007` (`SQLDataException`) |
| Numeric values that cannot be represented, including digit-only day values outside the supported range | `22003` |
| Unsupported qualifiers (`YEAR TO MONTH`, `WEEK`, `QUARTER`, `MILLISECOND`, `MICROSECOND`, including plurals, in both literal forms) and expression operands such as `INTERVAL (1+1) DAY` | `0A000` (`SQLFeatureNotSupportedException`); see [#352](https://github.com/Alipsa/JParq/issues/352) |

**Arithmetic, comparisons, and CAST**

- Year-month intervals (`YEAR`, `MONTH`, `YEAR TO MONTH`) and day-time intervals (`DAY` through `SECOND`)
  are separate SQL type families. Comparing, adding, or subtracting across families raises `42000`, including
  zero-valued operands, typed NULLs, and empty queries. Same-family operations combine their declared fields.
- `interval * numeric`, `numeric * interval`, and `interval / numeric` return intervals with the operand's
  fields and fractional precision. Results truncate toward zero at the last declared field. For example,
  `INTERVAL '5' DAY / 2` returns `2 DAY`, and `INTERVAL '1.000' SECOND / 3` returns `0.333 SECOND`.
  Division by zero raises `22012`; overflow, non-finite numeric operands, and numeric exponents beyond the
  supported exact-decimal arithmetic bound raise `22003` before scaling runs.
- `CAST(character_string AS INTERVAL qualifier)` parses character input into a `TemporalInterval`.
  For example, `CAST('1 02:03:04.5' AS INTERVAL DAY TO SECOND(3))` returns `1 02:03:04.500`.
  Character input may also contain a full interval literal, such as `INTERVAL '1' DAY`; a quoted character
  literal alone is invalid. Invalid text raises `22007`; values outside the target range or leading precision
  raise `22003`. Row evaluation reuses the CAST's compiled target fields and precision.
  CAST defaults to two leading digits and six fractional-second digits. Explicit fractional precision truncates
  excess digits. Casting compatible interval values changes the declared fields and truncates omitted fields.
  CAST retains interval metadata for NULLs and empty inputs.

**Values and JDBC**

- Intervals are returned as immutable `se.alipsa.jparq.helper.TemporalInterval` objects from `getObject()` and
  `getObject(column, TemporalInterval.class)`. Plain interval literals use the same representation.
- Interval columns report JDBC `Types.OTHER`, type name `INTERVAL`, and class `TemporalInterval` in metadata.
- `getString()` and explicit character casts use the result column's common interval declaration. The `qualifier()`
  and `fractionalPrecision()` accessors describe that declaration.
- `CASE`, `COALESCE`, `VALUES`, arrays, and set operations combine the widest field range and the largest
  fractional-second precision of their inputs, even inputs that produce no rows. For example, combining `1 DAY`
  and `36 HOUR` prints `1 00` and `1 12`, and all rows use the same fractional digits. A standalone
  `INTERVAL '90' MINUTE` still prints `90`. Positive values omit the optional plus sign. Nanoseconds are kept
  through materialization.
- Parentheses, `CASE`, `COALESCE`, `NULLIF`, aggregates, navigation window functions, and scalar subqueries keep
  interval metadata even for empty inputs or all-NULL results. Datetime operands in those expressions also keep
  their declared type and precision when used in subtraction.
- Non-window `SUM` and `AVG` over intervals fold the operands and return an interval: `AVG` divides the summed
  calendar months and day/time nanoseconds by the row count, truncating toward zero to the last declared
  field and the operand's fractional-second precision
  ([#365](https://github.com/Alipsa/JParq/issues/365)). For example, `AVG` of `INTERVAL '1' DAY` over 32 rows is
  `1`, and the average of `INTERVAL '1' YEAR` and three `INTERVAL '13' MONTH` values is `1-00`, twelve whole
  months. Totals are accumulated exactly, so cancellation and large averages do not overflow
  intermediate components. Mixing interval and non-interval operands within one aggregate raises `42000`,
  and a final result that exceeds the component or epoch comparison range raises `22003`. Day-leading
  results store whole days in the calendar component when they fit its integer field, matching single-field
  DAY literals and interval addition.
  Window `SUM`/`AVG` over intervals remain unsupported (`0A000`,
  [#676](https://github.com/Alipsa/JParq/issues/676)).
- Intervals keep their types through derived tables, CTEs, `VALUES`, `UNNEST`, `LATERAL` inputs, set operations,
  and scalar or predicate subqueries. Comparisons with intervals and `EXTRACT` work after materialization.
- Implicit conversion of intervals to text is an error; see [implicit conversion](#character-and-binary-types).

### Arrays

**Constructing arrays**

- Non-NULL scalar and array elements must share a common type and nesting depth. NULL elements are kept.
- Numeric elements, including leaves across sibling nested arrays, are promoted to a common numeric type. Mixing
  numbers with nested arrays, strings, or other incompatible types raises `SQLSyntaxErrorException` with SQLState
  `42000` when evaluated.
- Stored array columns and `ARRAY` constructors can be combined; nested reference arrays are normalized to lists,
  including in `ARRAY` subqueries.
- Computed arrays keep declared element types even when every element is NULL, including fixed-length character and
  varying binary declarations. Incompatible declared element types are rejected during planning with SQLState
  `42000`, including NULL elements in predicates, grouping, ordering, join conditions, and skipped subqueries.

**Temporal elements**

- Elements must have the same datetime fields (`DATE`, `TIME`, or `TIMESTAMP`), including across sibling nested
  arrays. `DATE`/`TIMESTAMP`, `DATE`/`TIME`, and `TIMESTAMP`/`TIME` combinations raise SQLState `42000`. Cast `DATE`
  elements to combine them with timestamps:
  `ARRAY[CAST(DATE '2020-01-01' AS TIMESTAMP), TIMESTAMP '2020-01-01 12:00:00']`.
- Compatible local and zoned timestamps or times are promoted to the zoned type. Promoted local values receive the
  SQL session time zone displacement (the JVM time zone's current offset), regardless of their own date, without
  adjusting local timestamp fields in daylight-saving gaps.
- Values are normalized to `java.sql.Date`, `java.sql.Time` (millisecond precision), `java.sql.Timestamp`,
  `OffsetTime`, or `OffsetDateTime`, keeping timestamp fractions and explicit offsets.

**Types through queries**

- Physical array and struct columns keep their types through derived tables, CTEs, and set operations, with matching
  source schemas available even for empty results.
- Computed arrays with unknown element declarations, and arrays with differing set-branch schemas in non-`LATERAL`
  derived tables and CTEs, infer element types from the returned values, recursively. Empty or all-NULL elements use
  a nullable `VARCHAR` element schema.

**Comparison and grouping**

- Predicates compare arrays by content, element by element, treating stored and computed arrays alike. A NULL
  element sorts before non-NULL elements, and when one array is a prefix of the other, the shorter array sorts first.
- `DISTINCT`, `GROUP BY`, set-operation keys, and window `PARTITION BY` compare struct fields and array elements by
  content, independently of Avro record names.

**JDBC access**

- `getObject()` returns every array value, stored or computed, as `Object[]`, including mixed set-operation results.
- `getArray(index)` and `getArray(label)` return detached JDBC `Array` objects; SQL NULL returns null and sets
  `wasNull()`. JDBC arrays expose element type metadata, `Object[]` contents, one-based slices, and INDEX/VALUE
  element result sets. `free()` releases the array; later reads raise `SQLException`.
- `CLOB` and `BLOB` array elements raise `SQLFeatureNotSupportedException` with SQLState `0A000`
  ([#452](https://github.com/Alipsa/JParq/issues/452)). Custom user-defined element mappings raise
  `SQLFeatureNotSupportedException` when requested.

### Maps

- Map keys and values are checked recursively for a common type, including numeric and temporal promotion across
  sibling maps. NULL values and empty maps do not constrain inferred types. Incompatible map contents raise SQLState
  `42000`.
- Map columns decode their values with the declared Avro value schema, like ARRAY elements: dates become JDBC date
  values, decimals `BigDecimal`, and timestamps JDBC timestamp values. NULL values and string keys are preserved,
  and nested containers decode recursively
  ([#313](https://github.com/Alipsa/JParq/issues/313)).

### Structs

- `getObject()` returns struct columns as Avro `GenericRecord` values. Fields keep their raw Avro representations:
  strings can be `Utf8`, dates epoch-day integers, decimals `ByteBuffer`, and timestamps stored longs. The record's
  schema describes the field types; nested struct fields are not decoded recursively.
- Struct elements in arrays must have matching field names and order, with compatible SQL field types resolved
  recursively. Numeric fields are promoted to a common type. Nullability, Avro type names, and storage properties do
  not distinguish SQL types. Incompatible struct schemas raise SQLState `42000`.
- Temporal fields keep the finer precision when units differ. Mixed nanosecond and coarser timestamp fields use
  lossless internal datetime text to preserve the full date range and nanosecond fractions:
  - UTC-only combinations keep their instants and decode as `Timestamp`, preserving the standalone JVM-zone view,
    even during daylight-saving overlaps.
  - Local-only combinations keep wall-clock fields and decode as `LocalDateTime` or `Timestamp`.
  - Mixed UTC-adjusted and local storage retains JDBC `TIMESTAMP` and the common wall-clock representation.
    A UTC-adjusted storage declaration does not introduce SQL `WITH TIME ZONE` semantics.
  - Actual `TIMESTAMP WITH TIME ZONE` fields promote compatible local fields to `OffsetDateTime` using the
    SQL-session displacement. UTC source fields retain their instants during that promotion.
  - Timestamp promotion overflow in physical encodings raises SQLState `22008`.

---

## Literals and parameters

**String literals**

- Escape an apostrophe by doubling it: `'O''Brien'` evaluates to `O'Brien`. JDBC `setString` values are escaped
  automatically.
- Untagged dollar-quoted strings (`$$...$$`) are supported and keep their contents literally, including apostrophes,
  identifier quotes, and comment markers: `$$it's$$` returns `it's`, and `$$a--b$$` returns `a--b`.
- Tagged forms such as `$tag$...$tag$` are not supported ([#476](https://github.com/Alipsa/JParq/issues/476)).
- JDBC parameter scanning does not yet recognize dollar quotes: parameter markers inside their contents, and real
  parameters after them, can be misidentified ([#296](https://github.com/Alipsa/JParq/issues/296)).

**Parameters**

- Positional `?` and named `:paramName` parameters; see the [JDBC support](jdbc.md#prepared-statements).
- For binary and datetime parameters, see [binary values](#character-and-binary-types) and
  [date and time](#date-and-time).

---

## JDBC result values

**Numeric getters** (`getByte`, `getShort`, `getInt`, `getLong`, `getFloat`, `getDouble`)

- Convert numeric text by column index and label.
- Return zero for SQL NULL, with `wasNull()` returning true.
- For text, follow numeric `CAST` rules: truncate integer fractions toward zero, reject invalid or non-finite text
  with SQLState `22018`, and reject range overflow with `22003`.
- Native numeric values use the same range checks as text: integer getters raise SQLState `22003` when a value
  does not fit the target instead of wrapping or saturating, and non-finite floating-point values are rejected
  from integer getters with SQLState `22018`.
- Floating-point getters keep NaN and infinity for stored `REAL` and `DOUBLE` values. Finite values beyond the
  target range raise SQLState `22003` instead of saturating: a `DECIMAL` beyond the floating-point range, or a
  finite `DOUBLE` beyond the `float` range through `getFloat`.
- `BOOLEAN` values convert to 1 for TRUE and 0 for FALSE.

**`getBigDecimal`, `getBoolean`, `getBytes`**

- `getBigDecimal` converts numbers, `BOOLEAN` (1 for TRUE, 0 for FALSE), and numeric text by column index and
  label, using the numeric `CAST` rules, and returns null for SQL NULL.
- `getBoolean` returns true for TRUE, '1', 't', 'yes', 'y', 'true', and non-zero numbers, and false for FALSE, '0',
  'f', 'no', 'n', 'false', blank text, zero numbers, and SQL NULL, with `wasNull()` returning true. Text matching
  uses the same rules as `CAST ... AS BOOLEAN`: it ignores the case of the words and leading or trailing characters
  with code point `U+0020` or below. Other text, such as '2', is not converted. Non-finite floating-point values
  (NaN and infinities) are rejected with SQLState `22018`.
- `getBytes` returns binary values unchanged, converts `VARCHAR` values to UTF-8 bytes, and returns null for SQL
  NULL.
- Values that cannot be converted raise `SQLDataException` with SQLState `22018`.

**Typed `getObject(column, Class)`**

- Supports numeric conversions, `BigDecimal`, `Boolean`, `byte[]`, `LocalDate`, `LocalTime`, `LocalDateTime`,
  `OffsetTime`, and `OffsetDateTime`.
- Numeric targets follow the numeric getter rules, including the range checks and the NaN and infinity handling for
  `Float` and `Double`, so `getObject(column, Long.class)` and `getLong` agree on the same value.
- `Boolean` sources convert with the same rules as `getBoolean`, and `byte[]` sources convert with the same rules as
  `getBytes`, so character sources become UTF-8 bytes.
- `TIME` conversions keep milliseconds; `TIMESTAMP` conversions keep nanoseconds.
- Datetime targets accept datetime and character sources. Numeric and Boolean sources raise `22005`.
- `OffsetTime` applies the JVM's current time zone offset before normalizing to UTC. `OffsetDateTime` converts the
  timestamp's instant to UTC. Existing offset values keep their offsets.
- SQL NULL returns null and sets `wasNull()`.

**Other values:** see [arrays](#arrays), [structs](#structs), [intervals](#intervals), and
[binary values](#character-and-binary-types).

---

## Statement cancellation

`Statement.cancel()` works while `executeQuery()` is aggregating, sorting, loading joins, or running nested queries,
and after a result has been returned.

- It requests closure without waiting for an active physical read. A pushed-down record filter can make the current
  read span the rest of a shard; cancellation does not interrupt a decoder in use.
- The running `executeQuery()` or in-flight `next()` throws `SQLException` with SQLState `57014` when it observes the
  cancellation, instead of returning a partial aggregate or reporting the end of results. This includes cancellation
  inside a correlated subquery evaluated during iteration.
- Nested queries share the outer cancellation state and preserve the outer result returned by
  `Statement.getResultSet()`, so cancellation between subquery calls also stops iteration.

---

## Errors and SQLStates

- SQL that JSqlParser rejects raises `SQLSyntaxErrorException` with SQLState `42000`.
- Syntax and numeric errors keep their preparation and nested query context in messages and cause chains.
- Projection evaluation failures are reported as `SQLException` with their original causes, including through result
  set getters.
- Non-Boolean predicates, such as `CASE WHEN cyl` or `NOT model`, raise `SQLSyntaxErrorException` with `42000`.
- Expression diagnostics keep the SQL structure but replace internal correlated bindings with `<outer value>`,
  including inside nested subqueries.
- Many errors are raised only when a value is evaluated, which can be during `next()` or a getter call.

| SQLState | Meaning in JParq |
| --- | --- |
| `0A000` | Feature not supported (some interval qualifiers, `LIMIT offset, count`, `FETCH ... WITH TIES`/`PERCENT` on `VALUES`, LOB array elements) |
| `21000` | Scalar subquery returned more than one row |
| `22001` | Cast result does not fit the character length |
| `22003` | Numeric value out of range or overflow |
| `22005` | Incompatible source type for typed `getObject` |
| `22007` | Invalid datetime or interval format |
| `22008` | Datetime field out of range |
| `22018` | Invalid character value for a numeric, boolean, or binary conversion |
| `22021` | Malformed UTF-8 in a character/binary conversion |
| `2201W` | Invalid `LIMIT`/`FETCH` row count |
| `2201X` | Invalid `OFFSET` row count |
| `42000` | Syntax error or invalid query (unknown names, type errors, unsupported constructs) |
| `42702` | Ambiguous column reference |
| `42803` | Ungrouped column reference |
| `57014` | Statement cancelled |

---

## Known deviations and open issues

These are known gaps relative to the SQL standard or expected behavior. Each is a bug to be fixed.

| Area | Issue |
| --- | --- |
| Aggregate `FILTER (WHERE ...)` is not supported | [#438](https://github.com/Alipsa/JParq/issues/438) |
| Correlated scalar subqueries used directly as aggregate arguments lose outer bindings | [#307](https://github.com/Alipsa/JParq/issues/307) |
| Window functions outside `SELECT` lists are not validated | [#350](https://github.com/Alipsa/JParq/issues/350) |
| Scalar function result types (and `UNNEST` type propagation through them) | [#424](https://github.com/Alipsa/JParq/issues/424) |
| Character metadata for concatenation and `CASE` | [#460](https://github.com/Alipsa/JParq/issues/460) |
| Some type checks run at execution instead of preparation | [#464](https://github.com/Alipsa/JParq/issues/464) |
| Source-first `CONVERT` rejects NULL inputs and parameterized decimal targets | [#465](https://github.com/Alipsa/JParq/issues/465) |
| Standard binary `SUBSTRING`, `POSITION`, `TRIM`, `OVERLAY`, and binary `LIKE` | [#461](https://github.com/Alipsa/JParq/issues/461) |
| `CLOB`/`BLOB` support, including array elements | [#452](https://github.com/Alipsa/JParq/issues/452) |
| Plain LOB lengths above `Integer.MAX_VALUE` | [#462](https://github.com/Alipsa/JParq/issues/462) |
| JSON path `[*]`, `[last]`, and ranges | [#303](https://github.com/Alipsa/JParq/issues/303) |
| JDBC parameter scanning inside dollar-quoted strings | [#296](https://github.com/Alipsa/JParq/issues/296) |
| Ordered-set aggregates with `WITHIN GROUP` (`PERCENTILE_CONT`, `LISTAGG`, ...) | [#473](https://github.com/Alipsa/JParq/issues/473) |
| Multi-field interval qualifiers (`YEAR TO MONTH`, ...) and `INTERVAL (expr) unit` | [#352](https://github.com/Alipsa/JParq/issues/352) |
| Interval leading-field precision is not enforced | [#474](https://github.com/Alipsa/JParq/issues/474) |
| `LATERAL` derived-table unbounded-decimal results (division, `ROUND`, `CEIL`, `FLOOR`, `TRUNC`, `MOD`) and `ARRAY` decimal expressions expose `VARCHAR` | [#475](https://github.com/Alipsa/JParq/issues/475), [#480](https://github.com/Alipsa/JParq/issues/480) |
| Tagged dollar-quoted strings fail with an unclassified error | [#476](https://github.com/Alipsa/JParq/issues/476) |
| `GROUP BY` and `DISTINCT` treat `-0.0` and `0.0` as different values | [#477](https://github.com/Alipsa/JParq/issues/477) |
| `WHERE` predicates are not pushed into parenthesized join groups (performance only) | [#478](https://github.com/Alipsa/JParq/issues/478) |
| Quoted mixed-case physical Parquet columns fail to bind | [#479](https://github.com/Alipsa/JParq/issues/479) |
| Equivalent correlation names are not rejected throughout the FROM clause | [#482](https://github.com/Alipsa/JParq/issues/482) |
| Recursive CTEs expose no numeric declaration, so they cannot combine in `CASE` and `DISTINCT` numeric branches | [#565](https://github.com/Alipsa/JParq/issues/565) |
| Window `SUM`/`AVG` over `INTERVAL` values is unsupported (`0A000`) | [#676](https://github.com/Alipsa/JParq/issues/676) |
