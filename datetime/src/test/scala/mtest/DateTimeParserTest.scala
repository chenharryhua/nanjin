package mtest

import cats.Alternative
import com.github.chenharryhua.nanjin.common.chrono.zones.sydneyTime
import com.github.chenharryhua.nanjin.datetime.{DateTimeParser, DateTimeRange}
import munit.FunSuite

import java.time.{LocalDate, LocalTime, ZoneId, ZonedDateTime}

class DateTimeParserTest extends FunSuite {

  val zoneId: ZoneId = sydneyTime
  val range: DateTimeRange = DateTimeRange(sydneyTime)

  test("1.Local Time") {
    val before = LocalDate.now(zoneId)
    val start = range.withStartTime("00:00:00").zonedStartTime.get
    val end = range.withEndTime("00:00:00").zonedEndTime.get
    val typedStart = range.withStartTime(LocalTime.MIDNIGHT).zonedStartTime.get
    val after = LocalDate.now(zoneId)
    val expected = Set(before, after).map(date => ZonedDateTime.of(date, LocalTime.MIDNIGHT, zoneId))

    assert(expected.contains(start))
    assert(expected.contains(end))
    assert(expected.contains(typedStart))
  }

  test("2.Local Date Time") {
    assert(
      range.withStartTime("2020-01-01T00:00:00").zonedStartTime.get == ZonedDateTime
        .of(LocalDate.of(2020, 1, 1), LocalTime.MIDNIGHT, zoneId))
  }

  test("3.Zoned Date Time") {
    val date =
      ZonedDateTime.of(LocalDate.of(2020, 1, 1), LocalTime.MIDNIGHT, zoneId)
    assert(range.withStartTime("2020-01-01T00:00+11:00[Australia/Melbourne]").zonedStartTime.get == date)

  }
  test("4.Offset Date Time") {
    val date =
      ZonedDateTime.of(LocalDate.of(2020, 1, 1), LocalTime.MIDNIGHT, zoneId)
    assert(range.withStartTime("2020-01-01T00:00+11:00").zonedStartTime.get == date)
  }

  test("5.empty parser always return failure") {
    assert(Alternative[DateTimeParser].empty.parse("2020-01-01T11:00+11:00[Australia/Sydney]").isLeft)
  }
}
