package se.alipsa.jparq.engine;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.sql.SQLDataException;
import java.sql.Time;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.StringJoiner;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.helper.TimeValues;

/**
 * Separates explicit SQL text conversion from implicit string operand coercion.
 */
public final class SqlText {

  /**
   * SQL timestamp character form, including seconds and significant fractions.
   * The offset follows the SQL time zone interval syntax, printing {@code +00:00}
   * for a zero offset.
   */
  private static final DateTimeFormatter OFFSET_TIMESTAMP = new DateTimeFormatterBuilder()
      .append(DateTimeFormatter.ISO_LOCAL_DATE).appendLiteral(' ').appendPattern("HH:mm:ss")
      .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).appendOffset("+HH:MM", "+00:00").toFormatter(Locale.ROOT);

  /**
   * SQL time character form with an explicit offset, printing {@code +00:00} for
   * a zero offset.
   */
  private static final DateTimeFormatter OFFSET_TIME = new DateTimeFormatterBuilder().appendPattern("HH:mm:ss")
      .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).appendOffset("+HH:MM", "+00:00").toFormatter(Locale.ROOT);

  /**
   * SQL time character form without an offset. Seconds are always printed and the
   * fraction uses the shortest valid literal form, omitted when zero.
   */
  private static final DateTimeFormatter TIME_TEXT = new DateTimeFormatterBuilder().appendPattern("HH:mm:ss")
      .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).toFormatter(Locale.ROOT);

  /**
   * SQL time character forms with an exact fractional digit width, indexed by the
   * source declared precision.
   */
  private static final DateTimeFormatter[] TIME_FORMATTERS = timeFormatters(false, null);

  /**
   * SQL time character forms with an exact fractional digit width and an explicit
   * offset, indexed by the source declared precision.
   */
  private static final DateTimeFormatter[] OFFSET_TIME_FORMATTERS = timeFormatters(true, "+00:00");

  /**
   * TIME WITH TIME ZONE forms for JSON text with an exact fractional digit width
   * and the single JSON offset style, indexed by the source declared precision: a
   * zero offset prints as the ISO-8601 {@code Z} designator.
   */
  private static final DateTimeFormatter[] JSON_OFFSET_TIME_FORMATTERS = timeFormatters(true, "Z");

  /** Prevents utility class instantiation. */
  private SqlText() {
  }

  /**
   * Converts a value to text while preserving SQL NULL.
   *
   * @param value
   *          the SQL value
   * @return its text, or null for SQL NULL
   * @throws IllegalArgumentException
   *           if binary data or an interval is used implicitly as text, carrying
   *           SQLState 42000
   */
  public static String valueOf(Object value) {
    validateStringOperand(value);
    return value == null ? null : value.toString();
  }

  /**
   * Converts a value for an explicit character CAST, preserving SQL NULL. Binary
   * inputs are decoded as UTF-8; reference arrays retain their element text
   * across materialization.
   *
   * @param value
   *          SQL value to convert
   *
   * @return UTF-8 binary text, SQL interval text, or the normal character
   *         representation
   * @throws IllegalArgumentException
   *           if binary data is not valid UTF-8, carrying SQLState 22021
   */
  public static String cast(Object value) {
    if (value instanceof byte[] bytes) {
      return decodeBinary(ByteBuffer.wrap(bytes));
    }
    if (value instanceof ByteBuffer buffer) {
      return decodeBinary(buffer.duplicate());
    }
    if (value instanceof Object[] array) {
      return arrayText(Arrays.asList(array));
    }
    if (value instanceof List<?> list) {
      return arrayText(list);
    }
    if (value instanceof OffsetDateTime timestamp) {
      return OFFSET_TIMESTAMP.format(timestamp);
    }
    if (value instanceof OffsetTime time) {
      return OFFSET_TIME.format(time);
    }
    if (value instanceof Time time) {
      return TIME_TEXT.format(TimeValues.toLocalTime(time));
    }
    if (value instanceof LocalTime local) {
      return TIME_TEXT.format(local);
    }
    return value == null ? null : value.toString();
  }

  /**
   * Renders a TIME value as SQL character text with the fractional digit count of
   * its source declaration. ISO/IEC 9075-2 6.13 GR 11 d) requires the interpreted
   * precision of the text to equal the precision of the source type, so a known
   * precision prints exactly that many fraction digits; an unknown precision, a
   * non-time value, or SQL NULL uses the shortest valid literal form. OffsetTime
   * values keep their SQL time zone interval offset.
   *
   * @param value
   *          time value, possibly null
   * @param precision
   *          source fractional-second digit count, or null when unknown
   * @return SQL time text, or null for SQL NULL
   */
  public static String timeText(Object value, Integer precision) {
    if (value == null) {
      return null;
    }
    if (value instanceof OffsetTime time) {
      return formatted(OFFSET_TIME_FORMATTERS, OFFSET_TIME, time, precision);
    }
    LocalTime local = value instanceof Time time
        ? TimeValues.toLocalTime(time)
        : value instanceof LocalTime wall ? wall : null;
    if (local == null) {
      return cast(value);
    }
    return formatted(TIME_FORMATTERS, TIME_TEXT, local, precision);
  }

  /**
   * Renders TIME WITH TIME ZONE as JSON text: a declared precision gives the same
   * SQL fractional width as the character text while the single JSON offset style
   * prints a zero offset as the ISO-8601 {@code Z} designator; an unknown
   * precision keeps the ISO form, which already prints {@code Z}.
   *
   * @param value
   *          offset time value, possibly null
   * @param precision
   *          declared fractional-second digit count, or null when unknown
   * @return JSON offset-time text, or null for SQL NULL
   */
  public static String jsonOffsetTimeText(OffsetTime value, Integer precision) {
    if (value == null) {
      return null;
    }
    return formatted(JSON_OFFSET_TIME_FORMATTERS, DateTimeFormatter.ISO_OFFSET_TIME, value, precision);
  }

  /**
   * Builds immutable exact-width SQL time formatters once for supported
   * fractional precisions.
   *
   * @param offset
   *          whether to append the SQL time zone interval offset
   * @param zeroOffset
   *          offset text printed for a zero offset, ignored without an offset
   * @return formatters indexed by fractional-second digit count
   */
  private static DateTimeFormatter[] timeFormatters(boolean offset, String zeroOffset) {
    DateTimeFormatter[] formatters = new DateTimeFormatter[10];
    for (int digits = 0; digits < formatters.length; digits++) {
      var builder = new DateTimeFormatterBuilder().appendPattern("HH:mm:ss");
      if (digits > 0) {
        builder.appendFraction(ChronoField.NANO_OF_SECOND, digits, digits, true);
      }
      if (offset) {
        builder.appendOffset("+HH:MM", zeroOffset);
      }
      formatters[digits] = builder.toFormatter(Locale.ROOT);
    }
    return formatters;
  }

  /**
   * Formats a temporal value with the exact-width formatter matching a declared
   * fractional-second digit count, falling back to the shortest valid form for an
   * unknown or unsupported digit count.
   *
   * @param formatters
   *          exact-width formatters indexed by fractional-second digit count
   * @param fallback
   *          shortest-form formatter used for an unknown or unsupported digit
   *          count
   * @param value
   *          value to format
   * @param precision
   *          declared fractional-second digit count, or null when unknown
   * @return formatted text
   */
  private static String formatted(DateTimeFormatter[] formatters, DateTimeFormatter fallback, TemporalAccessor value,
      Integer precision) {
    return precision != null && precision >= 0 && precision <= 9
        ? formatters[precision].format(value)
        : fallback.format(value);
  }

  /**
   * Renders ARRAY elements using the same explicit conversion as scalar values.
   *
   * @param values
   *          array elements
   * @return bracketed element text, including SQL NULL elements
   */
  private static String arrayText(List<?> values) {
    StringJoiner text = new StringJoiner(", ", "[", "]");
    for (Object value : values) {
      text.add(value == null ? "null" : cast(value));
    }
    return text.toString();
  }

  /**
   * Decodes UTF-8 bytes without replacing malformed or unmappable sequences.
   *
   * @param bytes
   *          binary input buffer
   * @return decoded character data
   * @throws IllegalArgumentException
   *           if bytes are not valid UTF-8, carrying SQLState 22021
   */
  private static String decodeBinary(ByteBuffer bytes) {
    try {
      return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT).decode(bytes).toString();
    } catch (CharacterCodingException failure) {
      throw new IllegalArgumentException("Binary data is not valid UTF-8",
          new SQLDataException("Character not in repertoire: invalid UTF-8", "22021", failure));
    }
  }

  /**
   * Rejects binary and interval operands in operations that require character
   * values.
   *
   * @param value
   *          the value, including nested SQL arrays
   * @throws IllegalArgumentException
   *           if binary data or an interval is used implicitly as text, carrying
   *           SQLState 42000
   */
  private static void validateStringOperand(Object value) {
    if (value instanceof byte[] || value instanceof ByteBuffer) {
      throw SqlExceptions.syntaxFailure("Binary data requires an explicit character cast for text operations");
    }
    if (value instanceof TemporalInterval) {
      throw SqlExceptions.syntaxFailure("INTERVAL requires an explicit character cast for text operations");
    }
    if (value instanceof Object[] array) {
      for (Object element : array) {
        validateStringOperand(element);
      }
    } else if (value instanceof Iterable<?> elements) {
      for (Object element : elements) {
        validateStringOperand(element);
      }
    }
  }
}
