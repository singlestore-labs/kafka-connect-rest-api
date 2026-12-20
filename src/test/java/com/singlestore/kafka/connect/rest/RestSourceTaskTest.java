package com.singlestore.kafka.connect.rest;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestSourceTaskTest {

    private static final long START = 1_700_000_000_000L;

    private MockApi api;
    private MutableClock clock;
    private Map<String, ?> requestedPartition;

    @BeforeEach
    void setUp() throws Exception {
        api = new MockApi();
        clock = new MutableClock(START);
    }

    @AfterEach
    void tearDown() {
        api.close();
    }

    // One request per fetch

    @Test
    void onceModeFetchesOneTimeThenStaysIdle() throws Exception {
        api.respond(200, "[{\"id\":1,\"name\":\"a\"},{\"id\":2,\"name\":\"b\"}]");
        RestSourceTask task = startTask(props(), null);

        List<SourceRecord> records = task.poll();

        assertEquals(2, records.size());
        assertEquals("{\"id\":1,\"name\":\"a\"}", value(records.get(0)));
        assertEquals("{\"id\":2,\"name\":\"b\"}", value(records.get(1)));
        for (SourceRecord record : records) {
            assertEquals("rest-api", record.topic());
            assertEquals(Map.of("url", url("/items")), record.sourcePartition());
            assertEquals(Schema.BYTES_SCHEMA, record.valueSchema());
            assertNull(record.key());
            assertEquals(START, record.timestamp());
        }
        assertEquals(Map.of("fetch_started_at", START, "record_index", 0L, "fetch_completed_at", START),
                records.get(0).sourceOffset());
        assertEquals(Map.of("fetch_started_at", START, "record_index", 1L, "fetch_completed_at", START),
                records.get(1).sourceOffset());

        assertTrue(task.poll().isEmpty());
        clock.advance(Duration.ofDays(30));
        assertTrue(task.poll().isEmpty());
        assertEquals(1, api.requestCount());
    }

    @Test
    void readsStoredOffsetForThisUrl() throws Exception {
        startTask(props(), null);

        assertEquals(Map.of("url", url("/items")), requestedPartition);
    }

    @Test
    void onceModeDoesNotFetchWhenStoredOffsetShowsAFinishedFetch() throws Exception {
        RestSourceTask task = startTask(props(), finishedFetchOffset(START - 5_000));

        assertTrue(task.poll().isEmpty());
        assertEquals(0, api.requestCount());
    }

    @Test
    void startsOverWhenStoredOffsetHasNoFinishedFetchAndNoResumePoint() throws Exception {
        api.respond(200, "[{\"id\":1}]");
        RestSourceTask task = startTask(props(), Map.of("fetch_started_at", START - 5_000, "record_index", 3L));

        assertEquals(1, task.poll().size());
        assertEquals("/items", api.lastRequestPath());
    }

    @Test
    void repeatModeFetchesAgainAfterTheInterval() throws Exception {
        api.respond(200, "[{\"id\":1}]").respond(200, "[{\"id\":1},{\"id\":2}]");
        RestSourceTask task = startTask(props("rest.fetch.mode", "repeat", "rest.repeat.interval.ms", "60000"), null);

        assertEquals(1, task.poll().size());
        clock.advance(Duration.ofMillis(59_999));
        assertTrue(task.poll().isEmpty());
        assertEquals(1, api.requestCount());

        clock.advance(Duration.ofMillis(1));
        List<SourceRecord> second = task.poll();

        assertEquals(2, second.size());
        assertEquals(START + 60_000, second.get(0).sourceOffset().get("fetch_started_at"));
        assertEquals(2, api.requestCount());
    }

    @Test
    void repeatModeWaitsForTheIntervalAfterAStoredFetch() throws Exception {
        api.respond(200, "[{\"id\":1}]");
        RestSourceTask task = startTask(props("rest.fetch.mode", "repeat", "rest.repeat.interval.ms", "60000"),
                finishedFetchOffset(START - 30_000));

        assertTrue(task.poll().isEmpty());
        assertEquals(0, api.requestCount());

        clock.advance(Duration.ofMillis(30_000));
        assertEquals(1, task.poll().size());
    }

    @Test
    void retriableErrorLeavesTheTaskReadyToFetchAgain() throws Exception {
        api.respond(503, "busy").respond(200, "[{\"id\":1}]");
        RestSourceTask task = startTask(props(), null);

        assertThrows(RetriableException.class, task::poll);
        assertEquals(1, task.poll().size());
        assertEquals(2, api.requestCount());
    }

    @Test
    void retriableFailurePausesBeforeItIsReported() throws Exception {
        api.respond(503, "busy");
        RestSourceTask task = new RestSourceTask(clock, 300);
        task.initialize(context(null));
        task.start(props());

        long started = System.nanoTime();
        assertThrows(RetriableException.class, task::poll);

        assertTrue(System.nanoTime() - started >= Duration.ofMillis(250).toNanos());
    }

    @Test
    void clientErrorFailsWithoutRetry() throws Exception {
        api.respond(404, "{\"error\":\"not found\"}");
        RestSourceTask task = startTask(props(), null);

        ConnectException e = assertThrows(ConnectException.class, task::poll);

        assertFalse(e instanceof RetriableException);
        assertTrue(e.getMessage().contains("HTTP 404"), e.getMessage());
        assertTrue(e.getMessage().contains("not found"), e.getMessage());
    }

    @Test
    void invalidJsonFails() throws Exception {
        api.respond(200, "<html>maintenance</html>");
        RestSourceTask task = startTask(props(), null);

        ConnectException e = assertThrows(ConnectException.class, task::poll);

        assertFalse(e instanceof RetriableException);
        assertTrue(e.getMessage().contains("not valid JSON"), e.getMessage());
    }

    @Test
    void contentAfterTheFirstJsonValueFails() throws Exception {
        api.respond(200, "{\"id\":1}\n{\"id\":2}\n").respond(200, "[{\"id\":1}] <html>");
        RestSourceTask task = startTask(props(), null);

        ConnectException ndjson = assertThrows(ConnectException.class, task::poll);
        ConnectException trailingJunk = assertThrows(ConnectException.class, task::poll);

        assertTrue(ndjson.getMessage().contains("not valid JSON"), ndjson.getMessage());
        assertTrue(trailingJunk.getMessage().contains("not valid JSON"), trailingJunk.getMessage());
    }

    @Test
    void emptyArrayEmitsNothingAndOnceModeStopsFetching() throws Exception {
        api.respond(200, "[]");
        RestSourceTask task = startTask(props(), null);

        assertTrue(task.poll().isEmpty());
        assertTrue(task.poll().isEmpty());
        assertEquals(1, api.requestCount());
    }

    @Test
    void emptyBodyEmitsNothing() throws Exception {
        api.respond(200, "");
        RestSourceTask task = startTask(props(), null);

        assertTrue(task.poll().isEmpty());
    }

    @Test
    void recordsPathSelectsANestedArray() throws Exception {
        api.respond(200, "{\"meta\":{\"count\":2},\"data\":{\"items\":[{\"id\":1},{\"id\":2}]}}");
        RestSourceTask task = startTask(props("rest.records.path", "data.items"), null);

        List<SourceRecord> records = task.poll();

        assertEquals(List.of("{\"id\":1}", "{\"id\":2}"), List.of(value(records.get(0)), value(records.get(1))));
    }

    @Test
    void valuesKeepNumbersAndTextExactlyAsSent() throws Exception {
        String row = "{\"price\":1.50,\"big\":123456789012345678901234567890,"
                + "\"precise\":0.1000000000000000055511151231257827,\"name\":\"José 🎉\",\"tags\":[\"a\",null],"
                + "\"nested\":{\"ok\":true}}";
        api.respond(200, "[" + row + "]");
        RestSourceTask task = startTask(props(), null);

        assertEquals(row, value(task.poll().get(0)));
    }

    @Test
    void sendsJsonAcceptAndUserAgentHeaders() throws Exception {
        api.respond(200, "[]");
        RestSourceTask task = startTask(props(), null);

        task.poll();

        assertEquals("application/json", api.lastRequestHeaders().getFirst("Accept"));
        assertTrue(api.lastRequestHeaders().getFirst("User-Agent").startsWith("singlestore-kafka-connect-rest/"));
    }

    @Test
    void stopEndsAnIdlePollImmediately() throws Exception {
        RestSourceTask task = new RestSourceTask(clock, 60_000);
        task.initialize(context(finishedFetchOffset(START)));
        task.start(props());

        task.stop();

        assertTimeout(Duration.ofSeconds(2), () -> assertTrue(task.poll().isEmpty()));
    }

    // Pagination

    @Test
    void readsEveryPageWithOnePollPerPage() throws Exception {
        api.respond(200, "[{\"id\":1},{\"id\":2}]").respond(200, "[{\"id\":3},{\"id\":4}]").respond(200, "[{\"id\":5}]");
        RestSourceTask task = startTask(props("rest.url", url("/items?size=2&page=1"),
                "rest.pagination.type", "page", "rest.pagination.page.size", "2"), null);

        List<SourceRecord> first = task.poll();
        List<SourceRecord> second = task.poll();
        List<SourceRecord> third = task.poll();

        assertEquals(List.of(2, 2, 1), List.of(first.size(), second.size(), third.size()));
        assertEquals(url("/items?size=2&page=2"), first.get(0).sourceOffset().get("resume_url"));
        assertEquals(url("/items?size=2&page=2"), first.get(1).sourceOffset().get("resume_url"));
        assertEquals(url("/items?size=2&page=3"), second.get(1).sourceOffset().get("resume_url"));
        assertEquals(Map.of("fetch_started_at", START, "record_index", 4L, "fetch_completed_at", START),
                third.get(0).sourceOffset());
        assertTrue(task.poll().isEmpty());
        assertEquals(List.of("/items?size=2&page=1", "/items?size=2&page=2", "/items?size=2&page=3"),
                api.requests().stream().map(MockApi.Request::uri).toList());
    }

    @Test
    void resumesFromTheStoredNextPage() throws Exception {
        api.respond(200, "[{\"id\":7}]");
        Map<String, Object> stored = Map.of("fetch_started_at", START - 9_000, "record_index", 5L,
                "resume_url", url("/items?size=2&page=4"));
        RestSourceTask task = startTask(props("rest.url", url("/items?size=2&page=1"),
                "rest.pagination.type", "page", "rest.pagination.page.size", "2"), stored);

        List<SourceRecord> records = task.poll();

        assertEquals("/items?size=2&page=4", api.lastRequestPath());
        assertEquals(Map.of("fetch_started_at", START - 9_000, "record_index", 6L, "fetch_completed_at", START),
                records.get(0).sourceOffset());
    }

    @Test
    void readsPastEmptyPagesWithinOnePoll() throws Exception {
        api.respond(200, "{\"data\": [], \"next\": \"c2\"}").respond(200, "{\"data\": [{\"id\": 1}], \"next\": null}");
        RestSourceTask task = startTask(props("rest.records.path", "data", "rest.pagination.type", "cursor",
                "rest.pagination.cursor.path", "next", "rest.pagination.param", "cursor"), null);

        List<SourceRecord> records = task.poll();

        assertEquals(1, records.size());
        assertEquals(List.of("/items", "/items?cursor=c2"), api.requests().stream().map(MockApi.Request::uri).toList());
    }

    @Test
    void failedPageIsRequestedAgain() throws Exception {
        api.respond(200, "{\"items\": [{\"id\": 1}], \"next\": \"/items?p=2\"}")
                .respond(503, "busy")
                .respond(200, "{\"items\": [{\"id\": 2}]}");
        RestSourceTask task = startTask(props("rest.records.path", "items", "rest.pagination.type", "next_url",
                "rest.pagination.next.url.path", "next"), null);

        List<SourceRecord> first = task.poll();
        assertEquals(url("/items?p=2"), first.get(0).sourceOffset().get("resume_url"));
        assertThrows(RetriableException.class, task::poll);
        assertEquals("{\"id\":2}", value(task.poll().get(0)));
        assertEquals(List.of("/items", "/items?p=2", "/items?p=2"),
                api.requests().stream().map(MockApi.Request::uri).toList());
    }

    @Test
    void emptyLastPageFinishesTheFetchOnTheNextPoll() throws Exception {
        api.respond(200, "[{\"id\":1},{\"id\":2}]").respond(200, "[]");
        RestSourceTask task = startTask(props("rest.url", url("/items?size=2&page=1"),
                "rest.pagination.type", "page", "rest.pagination.page.size", "2"), null);

        List<SourceRecord> records = task.poll();

        assertEquals(url("/items?size=2&page=2"), records.get(1).sourceOffset().get("resume_url"));
        assertNull(records.get(1).sourceOffset().get("fetch_completed_at"));
        assertTrue(task.poll().isEmpty());
        assertTrue(task.poll().isEmpty());
        assertEquals(2, api.requestCount());
    }

    @Test
    void stopEndsReadingPastEmptyPages() throws Exception {
        api.respond(200, "{\"data\": [], \"next\": \"c2\"}").respond(200, "{\"data\": [{\"id\": 1}]}");
        RestSourceTask task = startTask(props("rest.records.path", "data", "rest.pagination.type", "cursor",
                "rest.pagination.cursor.path", "next", "rest.pagination.param", "cursor"), null);

        task.stop();

        assertTrue(task.poll().isEmpty());
        assertEquals(1, api.requestCount());
    }

    @Test
    void pollTimeoutEndsReadingPastEmptyPages() throws Exception {
        api.respond(200, "{\"data\": [], \"next\": \"c2\"}")
                .respond(200, "{\"data\": [{\"id\": 1}], \"next\": null}");
        java.util.concurrent.atomic.AtomicLong now = new java.util.concurrent.atomic.AtomicLong(START);
        java.time.Clock advancing = new java.time.Clock() {
            @Override
            public java.time.ZoneId getZone() {
                return java.time.ZoneOffset.UTC;
            }

            @Override
            public java.time.Clock withZone(java.time.ZoneId zone) {
                return this;
            }

            @Override
            public java.time.Instant instant() {
                return java.time.Instant.ofEpochMilli(now.getAndAdd(100));
            }
        };
        RestSourceTask task = new RestSourceTask(advancing, 0);
        task.initialize(context(null));
        task.start(props("rest.records.path", "data", "rest.pagination.type", "cursor",
                "rest.pagination.cursor.path", "next", "rest.pagination.param", "cursor",
                "rest.poll.timeout.ms", "50"));

        assertTrue(task.poll().isEmpty());
        assertEquals(1, api.requestCount());
        assertEquals(1, task.poll().size());
        assertEquals(List.of("/items", "/items?cursor=c2"),
                api.requests().stream().map(MockApi.Request::uri).toList());
    }

    @Test
    void errorsHideTheQueryCredentialEvenInTheApisOwnLinks() throws Exception {
        api.respond(200, "{\"items\": [{\"id\": 1}], \"next\": \"/items?api_key=k3y&q=a b\"}");
        RestSourceTask task = startTask(props("rest.records.path", "items", "rest.pagination.type", "next_url",
                "rest.pagination.next.url.path", "next", "rest.auth.type", "query_param",
                "rest.auth.query.param", "api_key", "rest.auth.token", "k3y"), null);

        ConnectException e = assertThrows(ConnectException.class, task::poll);

        assertTrue(e.getMessage().contains("invalid next page URL"), e.getMessage());
        assertFalse(e.getMessage().contains("k3y"), e.getMessage());
        assertNotNull(e.getCause());
        assertFalse(e.getCause().getMessage().contains("k3y"), e.getCause().getMessage());
    }

    @Test
    void failsWhenPaginationDoesNotMoveOn() throws Exception {
        api.respond(200, "{\"items\": [{\"id\": 1}], \"next\": \"/items\"}");
        RestSourceTask task = startTask(props("rest.records.path", "items", "rest.pagination.type", "next_url",
                "rest.pagination.next.url.path", "next"), null);

        ConnectException e = assertThrows(ConnectException.class, task::poll);

        assertTrue(e.getMessage().contains("did not move on"), e.getMessage());
    }

    @Test
    void postsTheBodyAndPagesInIt() throws Exception {
        api.respond(200, "{\"items\": [{\"id\": 1}, {\"id\": 2}]}").respond(200, "{\"items\": [{\"id\": 3}]}");
        RestSourceTask task = startTask(props("rest.method", "POST", "rest.body", "{\"page\": 1, \"pageSize\": 2}",
                "rest.records.path", "items", "rest.pagination.type", "page", "rest.pagination.target", "body",
                "rest.pagination.page.size", "2"), null);

        List<SourceRecord> records = task.poll();

        assertEquals("{\"page\":2,\"pageSize\":2}", records.get(1).sourceOffset().get("resume_body"));
        assertEquals(1, task.poll().size());
        assertEquals(List.of("{\"page\": 1, \"pageSize\": 2}", "{\"page\":2,\"pageSize\":2}"),
                api.requests().stream().map(MockApi.Request::body).toList());
        assertEquals("POST", api.requests().get(1).method());
    }

    @Test
    void queryCredentialIsSentButNeverStoredInOffsets() throws Exception {
        api.respondWithHeaders(200, "[{\"id\": 1}]", Map.of("Link", "<" + url("/items?api_key=k3y&page=2") + ">; rel=\"next\""))
                .respond(200, "[{\"id\": 2}]");
        RestSourceTask task = startTask(props("rest.auth.type", "query_param", "rest.auth.query.param", "api_key",
                "rest.auth.token", "k3y", "rest.pagination.type", "link_header"), null);

        SourceRecord first = task.poll().get(0);
        task.poll();

        assertEquals(url("/items?page=2"), first.sourceOffset().get("resume_url"));
        assertEquals(List.of("/items?api_key=k3y", "/items?page=2&api_key=k3y"),
                api.requests().stream().map(MockApi.Request::uri).toList());
    }

    // Time window

    @Test
    void timeWindowStartsWhereThePreviousFetchEnded() throws Exception {
        api.respond(200, "[{\"id\": 1}]").respond(200, "[{\"id\": 2}]");
        RestSourceTask task = startTask(props("rest.url", url("/items?since={window_start}&until={window_end}"),
                "rest.window.start.initial", "PT1H", "rest.window.format", "epoch_seconds",
                "rest.fetch.mode", "repeat", "rest.repeat.interval.ms", "60000"), null);

        SourceRecord first = task.poll().get(0);
        clock.advance(Duration.ofMillis(60_000));
        task.poll();

        assertEquals(START - 3_600_000, first.sourceOffset().get("window_start"));
        assertEquals(START, first.sourceOffset().get("window_end"));
        long start = START / 1000;
        assertEquals(List.of("/items?since=" + (start - 3_600) + "&until=" + start,
                        "/items?since=" + start + "&until=" + (start + 60)),
                api.requests().stream().map(MockApi.Request::uri).toList());
    }

    @Test
    void timeWindowContinuesFromTheStoredFetch() throws Exception {
        api.respond(200, "[]");
        Map<String, Object> stored = new HashMap<>(finishedFetchOffset(START - 60_000));
        stored.put("window_end", START - 60_000);
        RestSourceTask task = startTask(props("rest.url", url("/items?since={window_start}"),
                "rest.window.start.initial", "P30D", "rest.window.format", "epoch_millis",
                "rest.fetch.mode", "repeat", "rest.repeat.interval.ms", "60000"), stored);

        task.poll();

        assertEquals("/items?since=" + (START - 60_000), api.lastRequestPath());
    }

    // CSV

    @Test
    void csvRowsBecomeJsonObjects() throws Exception {
        api.respond(200, "id;name\n1;Ada\n2;Zoë\n");
        RestSourceTask task = startTask(props("rest.response.format", "csv", "rest.csv.delimiter", ";"), null);

        List<SourceRecord> records = task.poll();

        assertEquals(List.of("{\"id\":\"1\",\"name\":\"Ada\"}", "{\"id\":\"2\",\"name\":\"Zoë\"}"),
                List.of(value(records.get(0)), value(records.get(1))));
        assertEquals("*/*", api.lastRequestHeaders().getFirst("Accept"));
    }

    private Map<String, String> props(String... settings) {
        Map<String, String> props = new HashMap<>();
        props.put("rest.url", url("/items"));
        for (int i = 0; i < settings.length; i += 2) {
            props.put(settings[i], settings[i + 1]);
        }
        return props;
    }

    /** The mock API's URL as text; it may contain placeholders, which URI does not allow. */
    private String url(String pathAndQuery) {
        return api.url("").toString() + pathAndQuery;
    }

    private RestSourceTask startTask(Map<String, String> props, Map<String, Object> storedOffset) {
        RestSourceTask task = new RestSourceTask(clock, 0);
        task.initialize(context(storedOffset));
        task.start(props);
        return task;
    }

    private static Map<String, Object> finishedFetchOffset(long completedAt) {
        return Map.of("fetch_started_at", completedAt, "record_index", 0L, "fetch_completed_at", completedAt);
    }

    private static String value(SourceRecord record) {
        return new String(assertInstanceOf(byte[].class, record.value()), StandardCharsets.UTF_8);
    }

    private SourceTaskContext context(Map<String, Object> storedOffset) {
        OffsetStorageReader reader = new OffsetStorageReader() {
            @Override
            public <T> Map<String, Object> offset(Map<String, T> partition) {
                requestedPartition = partition;
                return storedOffset;
            }

            @Override
            public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                throw new UnsupportedOperationException();
            }
        };
        return new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return Map.of();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return reader;
            }
        };
    }
}
