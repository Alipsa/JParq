package se.alipsa.jparq.helper;

import java.sql.Time;
import java.time.LocalTime;

/**
 * Reads JDBC time values into their local clock representations.
 *
 * <p>
 * The conversions live in this shared helper so the character text renderer and
 * the datetime functions read a JDBC time the same way without importing each
 * other.
 */
public final class TimeValues {

  /** Prevents utility class instantiation. */
  private TimeValues() {
  }

  /**
   * Reads a JDBC time's local clock fields including its stored milliseconds.
   *
   * @param time
   *          the JDBC time
   * @return the local time with millisecond precision
   */
  public static LocalTime toLocalTime(Time time) {
    return time.toLocalTime().withNano((int) Math.floorMod(time.getTime(), 1000L) * 1_000_000);
  }
}
