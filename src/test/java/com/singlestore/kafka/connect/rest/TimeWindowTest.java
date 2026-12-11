package com.singlestore.kafka.connect.rest;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TimeWindowTest {

    private static final Instant START = Instant.parse("2026-03-01T10:00:00Z");
    private static final Instant END = Instant.parse("2026-03-02T10:30:00Z");

    @Test
    void formatsTimes() {
        assertEquals("2026-03-01T10:00:00Z", new TimeWindow("iso", "").format(START));
        assertEquals("1772359200", new TimeWindow("epoch_seconds", "").format(START));
        assertEquals("1772359200000", new TimeWindow("epoch_millis", "").format(START));
        assertEquals("2026-03-01 10:00", new TimeWindow("yyyy-MM-dd HH:mm", "").format(START));
    }

    @Test
    void fillsUrlsWithEncodedValuesAndBodiesWithPlainText() {
        TimeWindow window = new TimeWindow("yyyy-MM-dd HH:mm", "");

        assertEquals("https://api.example.com/x?from=2026-03-01%2010:00&to=2026-03-02%2010:30",
                window.fillUrl("https://api.example.com/x?from={window_start}&to={window_end}", START, END));
        assertEquals("{\"from\": \"2026-03-01 10:00\"}", window.fillBody("{\"from\": \"{window_start}\"}", START, END));
    }

    @Test
    void initialStartIsATimeOrADurationBeforeTheFirstWindowEnd() {
        assertEquals(Instant.parse("2026-01-01T00:00:00Z"),
                new TimeWindow("iso", "2026-01-01T00:00:00.750Z").initialStart(END));
        assertEquals(END.minusSeconds(86_400), new TimeWindow("iso", "P1D").initialStart(END));
        assertEquals(END.minusSeconds(6 * 3_600), new TimeWindow("iso", "PT6H").initialStart(END));
        assertNull(new TimeWindow("iso", "").initialStart(END));
    }

    @Test
    void rejectsInvalidSettings() {
        assertThrows(IllegalArgumentException.class, () -> new TimeWindow("iso", "yesterday"));
        assertThrows(IllegalArgumentException.class, () -> new TimeWindow("iso", "P1M"));
        assertThrows(IllegalArgumentException.class, () -> new TimeWindow("bbbb-qq", ""));
    }

    @Test
    void acceptsOnlyKnownPlaceholders() {
        TimeWindow.checkPlaceholders("https://api.example.com/x?since={window_start}&until={window_end}");
        TimeWindow.checkPlaceholders("{\"filter\": {}, \"a\": {\"b\": 1}}");

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TimeWindow.checkPlaceholders("https://api.example.com/x?since={last_run}"));

        assertTrue(e.getMessage().contains("{last_run}"), e.getMessage());
        assertTrue(TimeWindow.usesWindow("x={window_end}"));
        assertFalse(TimeWindow.usesWindow("x=1"));
    }
}
