package jparq.helper;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Time;
import java.time.LocalTime;
import org.junit.jupiter.api.Test;
import se.alipsa.jparq.helper.TimeValues;

/**
 * Verifies the shared JDBC time reading helper used by the character text
 * renderer and the datetime functions.
 */
public class TimeValuesTest {

  /**
   * The shared reading keeps the stored millisecond fraction of the JDBC time, so
   * rendered text carries the fraction the storage holds.
   */
  @Test
  void toLocalTimeKeepsStoredMilliseconds() {
    for (int millis : new int[]{
        0, 250, 999
    }) {
      Time time = Time.valueOf("10:00:00");
      time.setTime(time.getTime() + millis);
      assertEquals(LocalTime.of(10, 0, 0, millis * 1_000_000), TimeValues.toLocalTime(time));
    }
  }
}
