/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.common.Rounding;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.DateHistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.DateIntervalWrapper;
import org.opensearch.test.OpenSearchTestCase;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class InfinoDateKeyTests extends OpenSearchTestCase {

    private static final long HOUR = 3_600_000L;
    /** A day in milliseconds, for an offset longer than the window around a change. */
    private static final long DAY = 24 * HOUR;
    /** More runs of one key than the hours around one change hold, whatever the offset. */
    private static final int MOST_RUNS_PER_CHANGE = 10;
    /** The source in UTC milliseconds, floored: how a date of no known unit is read. */
    private static final String MILLIS = "arrow_cast(date_trunc('millisecond', (ts)), 'Timestamp(Millisecond, Some(\"UTC\"))')";
    private static final String KOLKATA = "'Timestamp(Millisecond, Some(\"Asia/Kolkata\"))'";
    /** The source read as UTC, which a zoned key does before it reads it in the zone. */
    private static final String AS_UTC = "arrow_cast((ts), 'Timestamp(Millisecond, Some(\"UTC\"))')";

    /** A UTC bucket's start is a floor of the date's epoch milliseconds, an offset moving the date before and the start after. */
    public void testAUtcKeyFloorsEpochMilliseconds() {
        String utc = "'Timestamp(Millisecond, Some(\"UTC\"))'";
        String epoch = "arrow_cast(d, 'Int64')";
        assertEquals(
            "arrow_cast(" + epoch + " - ((" + epoch + " % 3600000) + 3600000) % 3600000, " + utc + ")",
            InfinoAggregationProcessor.Grouped.utcBin("d", HOUR, 0)
        );
        String shifted = "(" + epoch + " - (-21600000))";
        assertEquals(
            "arrow_cast(" + shifted + " - ((" + shifted + " % 86400000) + 86400000) % 86400000 + (-21600000), " + utc + ")",
            InfinoAggregationProcessor.Grouped.utcBin("d", 24 * HOUR, -6 * HOUR)
        );
    }

    /**
     * A column is read as it is only where every way of reading its table gives milliseconds: the Int64 of one in
     * micro- or nanoseconds would be taken for milliseconds and land in the wrong bucket.
     */
    public void testOnlyADateKnownToBeInMillisecondsIsReadAsItIs() {
        String millis = "Timestamp(ms, \"UTC\")";
        String micros = "Timestamp(µs)";
        String bare = InfinoAggregationProcessor.Grouped.utcBin("(\"ts\")", HOUR, 0);
        String floored = InfinoAggregationProcessor.Grouped.utcBin(MILLIS.replace("(ts)", "(\"ts\")"), HOUR, 0);
        assertEquals(bare, hourKey(new InfinoNative.ReadAs(millis, millis)));
        for (InfinoNative.ReadAs other : Arrays.asList(null, new InfinoNative.ReadAs(micros, micros), new InfinoNative.ReadAs(micros, millis), new InfinoNative.ReadAs(millis, micros))) {
            assertEquals(floored, hourKey(other));
        }
    }

    /** Dates of several tables are in milliseconds only where every table's are, whichever comes first. */
    public void testTablesReadAsOneAreInMillisecondsOnlyWhereEachIs() {
        Column millis = new Column("ts", "ts", false, false).readAs(new InfinoNative.ReadAs("Timestamp(ms, \"UTC\")", "Timestamp(ms, \"UTC\")"));
        Column micros = millis.readAs(new InfinoNative.ReadAs("Timestamp(µs)", "Timestamp(µs)"));
        for (List<Column> each : List.of(List.of(millis, millis), List.of(millis, micros), List.of(micros, millis), List.of(millis, millis, micros))) {
            Column one = new InfinoUnionColumns(each.stream().map(c -> Map.of("ts", c)).toList()).get("ts");
            assertEquals(each.toString(), !each.contains(micros), InfinoAggregationProcessor.heldInMillis(one));
        }
    }

    private static String hourKey(InfinoNative.ReadAs readAs) {
        Column ts = new Column("ts", "ts", false, false).readAs(readAs);
        InfinoAggregationProcessor.Source source = InfinoAggregationProcessor.Source.of(ts, Map.of("ts", ts), "t");
        return InfinoAggregationProcessor.Grouped.dateExpr("h", source, ZoneOffset.UTC, null, DateHistogramInterval.HOUR, 0).keyExpr();
    }

    /** The engine gives stock's bucket for any date: before 1970, on an edge, with a part of a millisecond, past what nanoseconds hold, or none. */
    public void testAUtcKeyIsStocksForAnyDate() {
        long[] intervals = { 1, 7, 60_000, HOUR, DAY, 7 * DAY };
        long[] offsets = { 0, 1, -6 * HOUR, 90_000 };
        List<Long> dates = new ArrayList<>(List.of(0L, -1L, 1L, HOUR, -HOUR, HOUR - 1, -HOUR - 1, -62_135_596_800_000L, 253_402_300_799_999L));
        for (int i = 0; i < 50; i++) {
            dates.add(randomLongBetween(-62_135_596_800_000L, 253_402_300_799_999L));
        }
        String rows = dates.stream().map(d -> "(" + d + ")").collect(Collectors.joining(", "));
        for (long ms : intervals) {
            for (long offset : offsets) {
                Rounding.Prepared stock = Rounding.builder(TimeValue.timeValueMillis(ms)).offset(offset).build().prepareForUnknown();
                String date = "arrow_cast(d, 'Timestamp(Millisecond, Some(\"UTC\"))')";
                String key = "arrow_cast(" + InfinoAggregationProcessor.Grouped.utcBin(date, ms, offset) + ", 'Int64')";
                for (Map<String, Object> row : InfinoNative.sqlRows("SELECT d, " + key + " AS k FROM (VALUES " + rows + ", (NULL)) AS t(d)")) {
                    Object d = row.get("d");
                    assertEquals(d + " by " + ms + " from " + offset, d == null ? null : (Object) stock.round(((Number) d).longValue()), row.get("k") == null ? null : ((Number) row.get("k")).longValue());
                }
            }
        }
        // A part of a millisecond before 1970 stays in the bucket before it.
        InfinoAggregationProcessor.Source finer = new InfinoAggregationProcessor.Source("d", SqlType.DATE, "[d]", null);
        String key = InfinoAggregationProcessor.Grouped.dateExpr("h", finer, ZoneOffset.UTC, null, DateHistogramInterval.HOUR, 0).keyExpr();
        List<Map<String, Object>> cut = InfinoNative.sqlRows("SELECT arrow_cast(" + key + ", 'Int64') AS k FROM (SELECT arrow_cast('1969-12-31T23:59:59.999500', 'Timestamp(Microsecond, None)') AS d)");
        assertEquals(-HOUR, ((Number) cut.get(0).get("k")).longValue());
    }

    /**
     * A zoned key is worked out in epoch milliseconds: the date's local
     * time is floored, and the floor read back as an instant with the
     * offset the zone has at the start the date's own offset gives. No
     * date_bin, so no date is out of its range, and no cast from wall-clock
     * time, which fails for a local time that happens twice.
     */
    public void testZonedKeyIsWorkedOutInEpochMilliseconds() {
        String key = InfinoAggregationProcessor.Grouped.zonedBin("(ts)", KOLKATA, HOUR, 0);
        String epoch = "arrow_cast(" + MILLIS + ", 'Int64')";
        String shifted = "(" + epoch + " - (0))";
        String local = "arrow_cast(to_local_time(arrow_cast(" + shifted + ", " + KOLKATA + ")), 'Int64')";
        String past = "(((" + local + " % 3600000) + 3600000) % 3600000)";
        String start = "(" + shifted + " - " + past + ")";
        String startLocal = "arrow_cast(to_local_time(arrow_cast(" + start + ", " + KOLKATA + ")), 'Int64')";
        assertEquals("arrow_cast(" + start + " + (" + local + " - " + past + ") - " + startLocal + " + (0), " + KOLKATA + ")", key);
        assertFalse(key, key.contains("date_bin"));
        assertFalse(key, key.contains("Timestamp(Millisecond, None)"));
    }

    /** As stock's offset rounding, an offset moves the instant before it is floored, and is added back to the start. */
    public void testZonedOffsetMovesTheInstant() {
        long offset = 6 * HOUR;
        String key = InfinoAggregationProcessor.Grouped.zonedBin("(ts)", KOLKATA, 24 * HOUR, offset);
        assertTrue(key, key.contains("(arrow_cast(" + MILLIS + ", 'Int64') - (21600000))"));
        assertTrue(key, key.contains("% 86400000) + 86400000) % 86400000)"));
        assertTrue(key, key.endsWith(" + (21600000), " + KOLKATA + ")"));
    }

    /**
     * dateExpr sends a zoned fixed interval through zonedBin, reading the
     * source in the zone first: alone, in a zone that still changes its
     * clocks and with no word of where the dates fall.
     */
    public void testDateExprSendsAZonedFixedIntervalThroughZonedBin() {
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        String london = "'Timestamp(Millisecond, Some(\"Europe/London\"))'";
        String key = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, ZoneId.of("Europe/London"), new DateHistogramInterval("2h"), null, 0).keyExpr();
        assertEquals(InfinoAggregationProcessor.Grouped.zonedBin("arrow_cast(" + AS_UTC + ", " + london + ")", london, 2 * HOUR, 0), key);
    }

    /**
     * A date is read as UTC before it is read in the request's zone. A
     * table written elsewhere may keep its dates with no zone, and a cast
     * straight to the zone takes such a date for local time there, which
     * moves every bucket by the zone's offset.
     */
    public void testAZonedKeyReadsTheDateAsUtcFirst() {
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        String london = "'Timestamp(Millisecond, Some(\"Europe/London\"))'";
        for (DateHistogramInterval unit : List.of(DateHistogramInterval.HOUR, DateHistogramInterval.MONTH)) {
            String key = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, ZoneId.of("Europe/London"), null, unit, 0).keyExpr();
            assertTrue(key, key.contains("arrow_cast(" + AS_UTC + ", " + london + ")"));
            assertFalse(key, key.contains("arrow_cast((ts), " + london + ")"));
        }
    }

    /**
     * A zone that no longer changes its clocks keeps one offset from its
     * last change on. Dates from then on, less an interval and a day, are
     * floored in UTC with the origin moved by the offset, and read in no
     * zone; only earlier dates go through the zone. Both give a key of the
     * zone's type.
     */
    public void testAZoneThatNoLongerChangesFloorsInUtc() {
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        ZoneId tz = ZoneId.of("Asia/Kolkata");
        // Read from this JVM's zone data (1945-10-14T17:30:00Z in most): builds differ on old dates.
        List<ZoneOffsetTransition> changes = tz.getRules().getTransitions();
        long lastChange = changes.get(changes.size() - 1).getInstant().toEpochMilli();
        long plusFiveThirty = 19_800_000L;
        assertEquals(List.of(new InfinoAggregationProcessor.Grouped.Steady(lastChange, null, plusFiveThirty)), InfinoAggregationProcessor.Grouped.steady(tz, null, null));

        String epoch = "arrow_cast(" + MILLIS + ", 'Int64')";
        String floor = "arrow_cast(" + InfinoAggregationProcessor.Grouped.utcBin(MILLIS, 2 * HOUR, -plusFiveThirty) + ", " + KOLKATA + ")";
        String zoned = InfinoAggregationProcessor.Grouped.zonedBin("arrow_cast(" + AS_UTC + ", " + KOLKATA + ")", KOLKATA, 2 * HOUR, 0);
        String fixed = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, tz, new DateHistogramInterval("2h"), null, 0).keyExpr();
        assertEquals("CASE WHEN " + epoch + " >= " + (lastChange + 2 * HOUR + 24 * HOUR) + " THEN " + floor + " ELSE " + zoned + " END", fixed);

        String hour = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, tz, null, DateHistogramInterval.HOUR, 0).keyExpr();
        String hourFloor = "arrow_cast(" + InfinoAggregationProcessor.Grouped.utcBin(MILLIS, HOUR, -plusFiveThirty) + ", " + KOLKATA + ")";
        assertEquals(
            "CASE WHEN " + epoch + " >= " + (lastChange + HOUR + 24 * HOUR) + " THEN " + hourFloor + " ELSE date_trunc('hour', arrow_cast(" + AS_UTC + ", " + KOLKATA + ")) END",
            hour
        );
    }

    /**
     * In a zone whose clocks skip part of an hour (Australia/Lord_Howe, 02:00
     * to 02:30), a calendar hour truncated into the skipped stretch comes back
     * off the hour; the key takes the hour before the change, as stock's
     * rounding does. A zone whose clocks skip whole hours only keeps the plain
     * truncation.
     */
    public void testAnHourSkippedInPartTakesTheHourBeforeTheChange() {
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        assertTrue(InfinoAggregationProcessor.Grouped.partHourGaps(ZoneId.of("Australia/Lord_Howe")));
        for (String whole : List.of("Europe/London", "America/New_York", "Asia/Kolkata", "UTC")) {
            assertFalse(whole, InfinoAggregationProcessor.Grouped.partHourGaps(ZoneId.of(whole)));
        }
        String lordHowe = "'Timestamp(Millisecond, Some(\"Australia/Lord_Howe\"))'";
        String trunc = "date_trunc('hour', arrow_cast(" + AS_UTC + ", " + lordHowe + "))";
        String hour = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, ZoneId.of("Australia/Lord_Howe"), null, DateHistogramInterval.HOUR, 0)
            .keyExpr();
        assertEquals(InfinoAggregationProcessor.Grouped.outOfGap(trunc), hour);
        assertTrue(hour, hour.contains("date_trunc('hour', " + trunc + " - INTERVAL '1 millisecond')"));
        // A minute is never skipped in part, nor is a day truncated this way.
        String day = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, ZoneId.of("Australia/Lord_Howe"), null, DateHistogramInterval.DAY, 0).keyExpr();
        assertFalse(day, day.contains("INTERVAL '1 millisecond'"));
        String london = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, ZoneId.of("Europe/London"), null, DateHistogramInterval.HOUR, 0).keyExpr();
        assertFalse(london, london.contains("INTERVAL '1 millisecond'"));
    }

    /**
     * A span over more of a zone's changes than one key spells out keeps the
     * newest: a span that ends now (Dashboards' "last N days") has its dates
     * next to the newest change. From April 2025 to October 2026,
     * Pacific/Chatham changes four times; the newest three are spelled out,
     * and around the newest each hour takes stock's key.
     */
    public void testASpanOverMoreChangesThanAKeySpellsOutKeepsTheNewest() {
        ZoneId tz = ZoneId.of("Pacific/Chatham");
        long from = Instant.parse("2025-04-01T00:00:00Z").toEpochMilli();
        long to = Instant.parse("2026-10-15T00:00:00Z").toEpochMilli();
        List<InfinoAggregationProcessor.Grouped.Steady> stretches = InfinoAggregationProcessor.Grouped.steady(tz, from, to);
        long newest = tz.getRules().previousTransition(Instant.ofEpochMilli(to)).getInstant().toEpochMilli();
        assertEquals(4, stretches.size());
        assertEquals(Long.valueOf(newest), stretches.get(stretches.size() - 1).from());
        for (int i = 1; i < stretches.size(); i++) {
            assertEquals(stretches.get(i - 1).until(), stretches.get(i).from());
        }
        DateIntervalWrapper wrapper = new DateIntervalWrapper();
        wrapper.calendarInterval(DateHistogramInterval.HOUR);
        Rounding rounding = wrapper.createRounding(tz, 0);
        Rounding.Prepared stock = rounding.prepare(from, to);
        List<InfinoAggregationProcessor.Grouped.Exact> exact = InfinoAggregationProcessor.Grouped.exactNear(stretches, rounding, HOUR, 0);
        for (long u = newest - HOUR; u <= newest + 2 * HOUR; u += 60_000L) {
            InfinoAggregationProcessor.Grouped.Exact in = null;
            for (InfinoAggregationProcessor.Grouped.Exact e : exact) {
                if (u >= e.from() && u <= e.to()) {
                    in = e;
                }
            }
            assertNotNull(Instant.ofEpochMilli(u) + " takes a key spelled out", in);
            assertEquals(Instant.ofEpochMilli(u).toString(), stock.round(u), in.key());
        }
    }

    /**
     * Around each clock change in the request's span, a calendar hour takes
     * stock's own key, minute by minute for three hours on each side: where
     * the clocks skip a whole hour from 02:45 (Pacific/Chatham, both ways),
     * from 00:01 (America/St_Johns before 2011), and by half an hour with an
     * offset (Australia/Lord_Howe). Truncating local time gives another key
     * there: in Chatham's spring change 03:45 local truncates to 04:00,
     * where stock's key is 02:00 in the offset before it.
     */
    public void testAnHourNearAChangeTakesStocksKey() {
        String[][] changes = {
            { "Pacific/Chatham", "2026-09-26T14:00:00Z" },
            { "Pacific/Chatham", "2026-04-04T14:00:00Z" },
            { "America/St_Johns", "2010-03-14T03:31:00Z" },
            { "America/St_Johns", "2010-11-07T02:31:00Z" },
            { "Australia/Lord_Howe", "2026-10-03T15:30:00Z" },
            { "Australia/Lord_Howe", "2026-04-04T15:00:00Z" } };
        long[] offsets = { 0, HOUR / 4, -HOUR / 4, HOUR / 2, 30 * DAY, -30 * DAY };
        for (String[] change : changes) {
            ZoneId tz = ZoneId.of(change[0]);
            // The change as this JVM's zone data has it: the instants above only place the window.
            long at = tz.getRules().nextTransition(Instant.parse(change[1]).minusSeconds(24 * 3600)).getInstant().toEpochMilli();
            for (long offset : offsets) {
                DateIntervalWrapper wrapper = new DateIntervalWrapper();
                wrapper.calendarInterval(DateHistogramInterval.HOUR);
                Rounding rounding = wrapper.createRounding(tz, offset);
                Rounding.Prepared stock = rounding.prepare(at + offset - 50 * HOUR, at + offset + 50 * HOUR);
                List<InfinoAggregationProcessor.Grouped.Exact> exact = InfinoAggregationProcessor.Grouped.exactNear(
                    InfinoAggregationProcessor.Grouped.steady(tz, at - 48 * HOUR, at + 48 * HOUR),
                    rounding,
                    HOUR,
                    offset
                );
                for (int i = 1; i < exact.size(); i++) {
                    assertEquals("the runs follow one another", exact.get(i - 1).to() + 1, exact.get(i).from());
                }
                // A long offset moves the window, and does not widen it.
                assertTrue(change[0] + " offset " + offset + ": " + exact.size() + " runs", exact.size() < MOST_RUNS_PER_CHANGE);
                // Stock rounds the date less the offset, so the dates near the change are near it plus the offset.
                for (long u = at + offset - HOUR; u <= at + offset + 2 * HOUR; u += 60_000L) {
                    String what = change[0] + " " + Instant.ofEpochMilli(u) + " offset " + offset;
                    InfinoAggregationProcessor.Grouped.Exact in = null;
                    for (InfinoAggregationProcessor.Grouped.Exact e : exact) {
                        if (u >= e.from() && u <= e.to()) {
                            in = e;
                        }
                    }
                    assertNotNull(what + " takes a key spelled out", in);
                    assertEquals(what, stock.round(u), in.key());
                }
            }
        }
        // Chatham's spring change: 14:05Z (03:50 local, +13:45) is in 02:00 +12:45 (13:15Z), as stock has it.
        ZoneId chatham = ZoneId.of("Pacific/Chatham");
        long from = Instant.parse("2026-09-26T00:00:00Z").toEpochMilli();
        long to = Instant.parse("2026-09-28T00:00:00Z").toEpochMilli();
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        String hour = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, chatham, null, DateHistogramInterval.HOUR, 0, from, to).keyExpr();
        long change = chatham.getRules().nextTransition(Instant.ofEpochMilli(from)).getInstant().toEpochMilli();
        // 13:15Z to the end of 14:14Z (02:00 to 02:45 +12:45, then 03:45 to 03:59 +13:45) is one bucket, keyed 13:15Z.
        long key = Instant.parse("2026-09-26T13:15:00Z").toEpochMilli();
        long last = change + HOUR / 4 - 1;
        assertTrue(hour, hour.contains(" BETWEEN " + key + " AND " + last + " THEN arrow_cast(" + key + ", "));
        // A day is truncated as before.
        String day = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, chatham, null, DateHistogramInterval.DAY, 0, from, to).keyExpr();
        assertFalse(day, day.contains(" BETWEEN " + change + " AND "));
    }

    /**
     * America/New_York changes on a local hour by a whole hour, and its
     * offsets are whole hours, so stock's hour key is the hour floored in
     * UTC on both sides of each change, which truncating local time gives.
     * A calendar hour over a year spells out no keys there: each would be
     * one more arm in every row's CASE.
     */
    public void testAWholeHourChangeSpellsOutNoKeys() {
        ZoneId tz = ZoneId.of("America/New_York");
        long from = Instant.parse("2026-01-01T00:00:00Z").toEpochMilli();
        long to = Instant.parse("2026-12-31T00:00:00Z").toEpochMilli();
        List<InfinoAggregationProcessor.Grouped.Steady> stretches = InfinoAggregationProcessor.Grouped.steady(tz, from, to);
        assertTrue("the year holds a change", stretches.size() > 1);
        for (long offset : new long[] { 0, HOUR / 4 }) {
            DateIntervalWrapper wrapper = new DateIntervalWrapper();
            wrapper.calendarInterval(DateHistogramInterval.HOUR);
            Rounding rounding = wrapper.createRounding(tz, offset);
            assertTrue(InfinoAggregationProcessor.Grouped.exactNear(stretches, rounding, HOUR, offset).isEmpty());
            Rounding.Prepared stock = rounding.prepare(from, to);
            for (int i = 0; i + 1 < stretches.size(); i++) {
                long at = stretches.get(i).until();
                for (long u = at - 3 * HOUR; u <= at + 3 * HOUR; u += 60_000L) {
                    assertEquals(Instant.ofEpochMilli(u) + " offset " + offset, Math.floorDiv(u - offset, HOUR) * HOUR + offset, stock.round(u));
                }
            }
        }
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        String hour = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, tz, null, DateHistogramInterval.HOUR, 0, from, to).keyExpr();
        assertFalse(hour, hour.matches("(?s).*THEN arrow_cast\\(-?\\d.*"));
    }

    /**
     * With an offset, a calendar hour truncated into a skipped part of an
     * hour is moved out of it too, as stock's offset rounding rounds the date
     * less the offset; with no span to spell keys out over, that is how
     * Australia/Lord_Howe gets stock's key.
     */
    public void testAnHourWithAnOffsetIsMovedOutOfAPartHourGap() {
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        String lordHowe = "'Timestamp(Millisecond, Some(\"Australia/Lord_Howe\"))'";
        String trunc = "date_trunc('hour', arrow_cast(" + AS_UTC + ", " + lordHowe + ") - INTERVAL '900000 milliseconds')";
        String hour = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, ZoneId.of("Australia/Lord_Howe"), null, DateHistogramInterval.HOUR, HOUR / 4)
            .keyExpr();
        assertEquals("(" + InfinoAggregationProcessor.Grouped.outOfGap(trunc) + " + INTERVAL '900000 milliseconds')", hour);
        // Zones that skip whole hours only, from a time off the hour, are not read row by row.
        for (String whole : List.of("Pacific/Chatham", "America/St_Johns", "America/Goose_Bay", "America/Moncton", "Asia/Gaza", "Asia/Hebron")) {
            assertFalse(whole, InfinoAggregationProcessor.Grouped.partHourGaps(ZoneId.of(whole)));
        }
    }

    /** A zone that is an offset and nothing else has no dates to send through a zone: the key is the floor alone. */
    public void testAZoneOfOneOffsetIsTheFloorAlone() {
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        String zone = "'Timestamp(Millisecond, Some(\"-03:00\"))'";
        String key = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, ZoneId.of("-03:00"), null, DateHistogramInterval.DAY, 0).keyExpr();
        assertEquals("arrow_cast(" + InfinoAggregationProcessor.Grouped.utcBin(MILLIS, 24 * HOUR, 3 * HOUR) + ", " + zone + ")", key);
        assertFalse(key, key.contains("to_local_time"));
        assertFalse(key, key.contains("date_trunc('day'"));
    }

    /**
     * In a zone that still changes its clocks, the span the request gives
     * says which stretches its dates fall in: a week in one stretch floors
     * between that stretch's ends, and a span across a change floors on each
     * side of it. A week, month or year has no one length, and is always
     * read in the zone.
     */
    public void testASpanChoosesTheStretchesOfAZoneThatChanges() {
        InfinoAggregationProcessor.Source ts = new InfinoAggregationProcessor.Source("ts", SqlType.DATE, "[ts]", null);
        ZoneId tz = ZoneId.of("America/Los_Angeles");
        long from = Instant.parse("2025-12-01T08:00:00Z").toEpochMilli();
        long to = Instant.parse("2025-12-08T08:00:00Z").toEpochMilli();
        long pst = Instant.parse("2025-11-02T09:00:00Z").toEpochMilli();
        long pdt = Instant.parse("2026-03-08T10:00:00Z").toEpochMilli();
        assertEquals(List.of(new InfinoAggregationProcessor.Grouped.Steady(pst, pdt, -8 * HOUR)), InfinoAggregationProcessor.Grouped.steady(tz, from, to));
        String week = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, tz, null, DateHistogramInterval.HOUR, 0, from, to).keyExpr();
        assertTrue(week, week.startsWith("CASE WHEN arrow_cast(" + MILLIS + ", 'Int64') BETWEEN " + (pst + 25 * HOUR) + " AND " + (pdt - 1) + " THEN arrow_cast("));
        assertTrue(week, week.endsWith(" ELSE date_trunc('hour', arrow_cast(" + AS_UTC + ", 'Timestamp(Millisecond, Some(\"America/Los_Angeles\"))')) END"));

        List<InfinoAggregationProcessor.Grouped.Steady> across = InfinoAggregationProcessor.Grouped.steady(tz, pst - 24 * HOUR, pst + 24 * HOUR);
        assertEquals(2, across.size());
        assertEquals(-7 * HOUR, across.get(0).offsetMillis());
        assertEquals(Long.valueOf(pst), across.get(0).until());
        assertEquals(new InfinoAggregationProcessor.Grouped.Steady(pst, pdt, -8 * HOUR), across.get(1));
        assertEquals(4, InfinoAggregationProcessor.Grouped.steady(tz, 0L, to).size());
        assertEquals(List.of(), InfinoAggregationProcessor.Grouped.steady(tz, null, null));

        String month = InfinoAggregationProcessor.Grouped.dateExpr("h", ts, tz, null, DateHistogramInterval.MONTH, 0, from, to).keyExpr();
        assertEquals("date_trunc('month', arrow_cast(" + AS_UTC + ", 'Timestamp(Millisecond, Some(\"America/Los_Angeles\"))'))", month);
    }

    /**
     * The floor gives stock's key for every date it takes: minute by minute
     * for four days around a change, with the request's span set across it,
     * in zones whose clocks move an hour in the small hours, by half an hour
     * (Lord Howe), at midnight (Santiago, Havana), and in one whose last
     * change is long past (Kolkata), for fixed intervals and for a calendar
     * minute, hour and day, with and without an offset. The dates nearest
     * the change are not floored, and most of the rest are.
     */
    public void testFlooredKeysMatchStock() {
        String[][] changes = {
            { "Europe/London", "2026-03-29T01:00:00Z", "2026-10-25T01:00:00Z" },
            { "America/Los_Angeles", "2026-03-08T10:00:00Z", "2026-11-01T09:00:00Z" },
            { "Australia/Lord_Howe", "2026-04-04T15:00:00Z", "2026-10-03T15:30:00Z" },
            { "America/Santiago", "2026-04-05T03:00:00Z", "2026-09-06T04:00:00Z" },
            { "America/Havana", "2026-03-08T05:00:00Z", "2026-11-01T05:00:00Z" },
            { "Asia/Kolkata", "1945-10-14T17:30:00Z" } };
        long[] intervals = { HOUR / 2, HOUR, 3 * HOUR, 24 * HOUR };
        DateHistogramInterval[] units = { DateHistogramInterval.MINUTE, DateHistogramInterval.HOUR, DateHistogramInterval.DAY };
        long[] unitMillis = { 60_000L, HOUR, 24 * HOUR };
        long[] offsets = { 0, HOUR / 2, -2 * HOUR };
        for (String[] change : changes) {
            ZoneId tz = ZoneId.of(change[0]);
            for (int c = 1; c < change.length; c++) {
                long at = Instant.parse(change[c]).toEpochMilli();
                long from = at - 96 * HOUR;
                long to = at + 96 * HOUR;
                for (long offset : offsets) {
                    for (int i = 0; i < intervals.length + units.length; i++) {
                        boolean fixed = i < intervals.length;
                        long ms = fixed ? intervals[i] : unitMillis[i - intervals.length];
                        DateIntervalWrapper wrapper = new DateIntervalWrapper();
                        if (fixed) {
                            wrapper.fixedInterval(new DateHistogramInterval(ms + "ms"));
                        } else {
                            wrapper.calendarInterval(units[i - intervals.length]);
                        }
                        Rounding.Prepared stock = wrapper.createRounding(tz, offset).prepare(from - 50 * HOUR, to + 50 * HOUR);
                        int floored = 0;
                        int all = 0;
                        for (long u = from; u <= to; u += 60_000L) {
                            Long key = flooredKey(tz, u, ms, offset, from, to);
                            all++;
                            if (key == null) {
                                continue;
                            }
                            floored++;
                            String what = change[0] + " " + Instant.ofEpochMilli(u) + (fixed ? " every " + ms : " calendar " + ms) + " offset " + offset;
                            assertEquals(what, stock.round(u), key.longValue());
                            // The zone's last change before the date, as this JVM's zone data has it: the
                            // data differs between JDK builds, so the instants above only place the window.
                            ZoneOffsetTransition last = tz.getRules().previousTransition(Instant.ofEpochMilli(u + 1));
                            assertTrue(
                                what + " is floored within a day after the change",
                                last == null || u >= last.getInstant().toEpochMilli() + 24 * HOUR
                            );
                        }
                        assertTrue(change[0] + " floors most dates: " + floored + " of " + all, floored > all / 2);
                    }
                }
            }
        }
    }

    /**
     * {@link InfinoAggregationProcessor.Grouped#steadyBin}'s choice and
     * arithmetic in Java: the floor of {@code epoch} in the first stretch
     * that takes it, or null for a date that goes through the zone.
     */
    private static Long flooredKey(ZoneId tz, long epoch, long ms, long offset, long from, long to) {
        for (InfinoAggregationProcessor.Grouped.Steady s : InfinoAggregationProcessor.Grouped.steady(tz, from, to)) {
            Long lo = s.first(ms, offset);
            Long hi = s.last(offset);
            if ((lo == null || epoch >= lo) && (hi == null || epoch <= hi)) {
                long moved = offset - s.offsetMillis();
                long shifted = epoch - moved;
                return shifted - Math.floorMod(shifted, ms) + moved;
            }
        }
        return null;
    }

    /**
     * In Europe/London on 2026-10-25 01:00-02:00 local happens twice: an
     * hour's bucket starts at both 00:00Z (BST) and 01:00Z (GMT), as stock's;
     * the day's bucket starts at its BST midnight on both sides of the
     * change. On 2026-03-29 01:00-02:00 local does not happen: the hour after
     * 00:00Z starts at 01:00Z (02:00 BST).
     */
    public void testZonedKeysAcrossLondonsChanges() {
        ZoneId london = ZoneId.of("Europe/London");
        assertEquals(Instant.parse("2026-10-25T00:00:00Z").toEpochMilli(), key(london, "2026-10-25T00:40:00Z", HOUR, 0));
        assertEquals(Instant.parse("2026-10-25T01:00:00Z").toEpochMilli(), key(london, "2026-10-25T01:20:00Z", HOUR, 0));
        assertEquals(Instant.parse("2026-10-25T01:30:00Z").toEpochMilli(), key(london, "2026-10-25T01:50:00Z", HOUR / 2, 0));
        assertEquals(Instant.parse("2026-10-24T23:00:00Z").toEpochMilli(), key(london, "2026-10-25T00:10:00Z", 24 * HOUR, 0));
        assertEquals(Instant.parse("2026-10-24T23:00:00Z").toEpochMilli(), key(london, "2026-10-25T12:00:00Z", 24 * HOUR, 0));
        assertEquals(Instant.parse("2026-03-29T00:00:00Z").toEpochMilli(), key(london, "2026-03-29T00:50:00Z", HOUR, 0));
        assertEquals(Instant.parse("2026-03-29T01:00:00Z").toEpochMilli(), key(london, "2026-03-29T01:10:00Z", HOUR, 0));
        assertEquals(Instant.parse("2026-03-29T00:00:00Z").toEpochMilli(), key(london, "2026-03-29T12:00:00Z", 24 * HOUR, 0));
    }

    /**
     * The key's arithmetic, minute by minute for two days around each
     * change of 2026, gives stock's rounding's key: in zones whose clocks
     * move an hour at 01:00 or 02:00 local, by half an hour (Lord Howe), and
     * by an hour at midnight (Santiago), for intervals from 30m to a day,
     * with and without an offset.
     */
    public void testZonedKeysMatchStockAcrossChanges() {
        String[][] changes = {
            { "Europe/London", "2026-03-29T01:00:00Z", "2026-10-25T01:00:00Z" },
            { "America/New_York", "2026-03-08T07:00:00Z", "2026-11-01T06:00:00Z" },
            { "Australia/Lord_Howe", "2026-04-04T15:00:00Z", "2026-10-03T15:30:00Z" },
            { "America/Santiago", "2026-04-05T03:00:00Z", "2026-09-06T04:00:00Z" } };
        long[] intervals = { HOUR / 2, HOUR, 3 * HOUR, 24 * HOUR };
        long[] offsets = { 0, HOUR / 2, -2 * HOUR };
        for (String[] change : changes) {
            ZoneId tz = ZoneId.of(change[0]);
            for (int c = 1; c < change.length; c++) {
                long at = Instant.parse(change[c]).toEpochMilli();
                for (long ms : intervals) {
                    for (long offset : offsets) {
                        DateIntervalWrapper wrapper = new DateIntervalWrapper();
                        wrapper.fixedInterval(new DateHistogramInterval(ms + "ms"));
                        Rounding.Prepared stock = wrapper.createRounding(tz, offset).prepare(at - 50 * HOUR, at + 50 * HOUR);
                        for (long u = at - 48 * HOUR; u <= at + 48 * HOUR; u += 60_000L) {
                            assertEquals(change[0] + " " + Instant.ofEpochMilli(u) + " every " + ms + " offset " + offset, stock.round(u), key(tz, u, ms, offset));
                        }
                    }
                }
            }
        }
    }

    /**
     * A composite date source's after key is read with the source's format,
     * as stock reads it. A date with no offset of its own is local time in the
     * source's zone: "2017-10-20" in -02:00 is 02:00Z, so the page after it
     * leaves out that day's bucket. One with an offset is that instant. A
     * source with no format, whose key is epoch milliseconds, reads only
     * those, and date math on now is refused.
     */
    public void testCompositeAfterKeyIsReadWithTheSourcesFormat() {
        DateHistogramValuesSourceBuilder iso = new DateHistogramValuesSourceBuilder("d").field("d")
            .calendarInterval(DateHistogramInterval.DAY)
            .timeZone(ZoneId.of("-02:00"))
            .format("iso8601");
        assertEquals("'2017-10-20T02:00:00Z'", afterLiteral(iso, "2017-10-20"));
        assertEquals("'2017-10-21T02:00:00Z'", afterLiteral(iso, "2017-10-21T00:00:00.000-02:00"));
        assertEquals("'2017-10-20T02:00:00Z'", afterLiteral(iso, "2017-10-20T15:00:00||/d"));
        Exception now = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> afterLiteral(iso, "now-1d"));
        assertTrue(now.getMessage(), now.getMessage().contains("after key [now-1d] for [d] that its format does not read"));
        DateHistogramValuesSourceBuilder raw = new DateHistogramValuesSourceBuilder("d").field("d")
            .calendarInterval(DateHistogramInterval.HOUR)
            .timeZone(ZoneId.of("America/New_York"));
        assertEquals("'2017-11-05T06:00:00Z'", afterLiteral(raw, 1509861600000L));
        assertEquals("'2017-11-05T06:00:00Z'", afterLiteral(raw, "1509861600000"));
        Exception date = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> afterLiteral(raw, "2017-11-04T23:00"));
        assertTrue(date.getMessage(), date.getMessage().contains("after key [2017-11-04T23:00] for [d] that its format does not read"));
    }

    /** A composite's key over the dates themselves is epoch milliseconds too, unless the source names a format. */
    public void testACompositeKeyOfADateIsItsMillisecondsWithoutAFormat() {
        TermsValuesSourceBuilder raw = new TermsValuesSourceBuilder("d").field("d");
        assertEquals("1509861600000", String.valueOf(composite(raw, 1509861600000L).sources.get(0).format().format(1509861600000L)));
        TermsValuesSourceBuilder iso = new TermsValuesSourceBuilder("d").field("d").format("iso8601");
        assertEquals("2017-11-05T06:00:00.000Z", composite(iso, "2017-11-05T06:00:00Z").sources.get(0).format().format(1509861600000L));
    }

    /** The after literal a composite over a date column [d] makes of {@code after} for its one source. */
    private static String afterLiteral(CompositeValuesSourceBuilder<?> source, Object after) {
        return (String) composite(source, after).after[0];
    }

    /** A composite over a date column [d] with one source, for the page after {@code after}. */
    private static InfinoAggregationProcessor.Composite composite(CompositeValuesSourceBuilder<?> source, Object after) {
        CompositeAggregationBuilder c = new CompositeAggregationBuilder("c", List.of(source)).aggregateAfter(Map.of("d", after));
        Map<String, Column> cols = Map.of("d", new Column("d", "ts", false, false));
        long now = Instant.parse("2026-01-01T00:00:00Z").toEpochMilli();
        return InfinoAggregationProcessor.Composite.of(c, cols, "t", InfinoAggregationProcessor.Leaves.NONE, null, now);
    }

    private static long key(ZoneId tz, String at, long ms, long offset) {
        return key(tz, Instant.parse(at).toEpochMilli(), ms, offset);
    }

    /** {@link InfinoAggregationProcessor.Grouped#zonedBin}'s arithmetic, step by step, in Java. */
    private static long key(ZoneId tz, long epoch, long ms, long offset) {
        long shifted = epoch - offset;
        long local = localMillis(tz, shifted);
        long past = ((local % ms) + ms) % ms;
        long start = shifted - past;
        return start + (local - past) - localMillis(tz, start) + offset;
    }

    private static long localMillis(ZoneId tz, long epoch) {
        return epoch + tz.getRules().getOffset(Instant.ofEpochMilli(epoch)).getTotalSeconds() * 1000L;
    }
}
