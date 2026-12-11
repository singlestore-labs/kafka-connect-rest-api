package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.FetchMode;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.ResponseFormat;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Reads the configured endpoint and emits one {@link SourceRecord} per record.
 *
 * <p>A <em>fetch</em> reads all of the endpoint's data, page by page. Each poll() returns one
 * page with records, so each such page is one SingleStore batch. Empty pages are skipped, and
 * the task reads ahead to the next page with records, so it knows whether a page is the last
 * one with data. With {@code rest.fetch.mode=once} the task fetches one time and then stays
 * idle. With {@code repeat} it fetches again {@code rest.repeat.interval.ms} after the previous
 * fetch finished.
 *
 * <p>Each record's value is the record serialized as JSON bytes.
 *
 * <p>Offsets: the source partition is {@code {"url": <rest.url>}}. Every record carries
 * {@code fetch_started_at}, which identifies its fetch, its {@code record_index} within the
 * fetch, and {@code window_start}/{@code window_end} when the time window placeholders are used.
 * It also says where to resume: {@code resume_url} (and {@code resume_body} for POST) is the
 * request for the record's own page, or for the next page with records on a page's last
 * record. The last record of a fetch carries {@code fetch_completed_at} instead. SingleStore stores the offset of
 * the last record in each successful batch, so a restarted task continues with the next page,
 * or knows that the fetch finished and when the next one is due. A fetch that returns no
 * records stores nothing, so after a restart the task fetches again.
 */
public class RestSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(RestSourceTask.class);

    static final String PARTITION_URL = "url";
    static final String OFFSET_FETCH_STARTED_AT = "fetch_started_at";
    static final String OFFSET_RECORD_INDEX = "record_index";
    static final String OFFSET_WINDOW_START = "window_start";
    static final String OFFSET_WINDOW_END = "window_end";
    static final String OFFSET_RESUME_URL = "resume_url";
    static final String OFFSET_RESUME_BODY = "resume_body";
    static final String OFFSET_FETCH_COMPLETED_AT = "fetch_completed_at";

    /**
     * How long poll() pauses before returning no records or reporting a retriable failure, so
     * callers do not call it in a tight loop. Kafka Connect calls poll() again at once after a
     * retriable failure; SingleStore restarts the task after a failed batch anyway.
     */
    private static final long DEFAULT_PAUSE_MS = 1_000;

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            // Reject a body with anything after the first JSON value (for example NDJSON),
            // instead of silently reading only the first value.
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            // Keep decimals numerically exact instead of rounding them to doubles.
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
            // Write characters such as emoji as plain UTF-8 rather than escaped surrogate pairs.
            .enable(JsonWriteFeature.COMBINE_UNICODE_SURROGATES_IN_UTF8)
            .build();

    /** A fetch in progress: the request for its next page and what to record in offsets. */
    private record Fetch(long startedAt, Instant windowStart, Instant windowEnd, RestRequest request,
                         long recordIndex) {

        Fetch nextPage(RestRequest next, int recordsOnPage) {
            return new Fetch(startedAt, windowStart, windowEnd, next, recordIndex + recordsOnPage);
        }
    }

    /** A page read from the API: its request, its records, and the next page's request (null if last). */
    private record Page(RestRequest request, List<JsonNode> rows, RestRequest next) {
    }

    private final Clock clock;
    private final long pauseMs;
    private final CountDownLatch stopped = new CountDownLatch(1);

    private RestSourceConnectorConfig config;
    private RequestAuth auth;
    private RestClient client;
    private Paginator paginator;
    private RecordExtractor jsonRecords;
    private CsvRecords csvRecords;
    private Map<String, String> sourcePartition;

    /** The fetch in progress, or null between fetches. */
    private Fetch fetch;
    /** A page with records that was read ahead; the next poll() returns it. */
    private Page pendingPage;
    /** Wall-clock time (epoch millis) when the next fetch may start. {@code Long.MAX_VALUE} means never. */
    private long nextFetchAtMs;
    /** End of the last finished fetch's time window: the start of the next one. */
    private Instant lastWindowEnd;

    public RestSourceTask() {
        this(Clock.systemUTC(), DEFAULT_PAUSE_MS);
    }

    /** For tests: a controllable clock and a short pause. */
    RestSourceTask(Clock clock, long pauseMs) {
        this.clock = clock;
        this.pauseMs = pauseMs;
    }

    @Override
    public String version() {
        return Version.get();
    }

    @Override
    public void start(Map<String, String> props) {
        config = new RestSourceConnectorConfig(props);
        auth = RequestAuth.from(config);
        boolean csv = config.responseFormat() == ResponseFormat.CSV;
        client = new RestClient(config.connectTimeout(), config.requestTimeout(), config.method(),
                config.headers(), csv ? "*/*" : "application/json", auth);
        paginator = Paginator.create(config);
        jsonRecords = new RecordExtractor(config.recordsPath());
        csvRecords = csv ? new CsvRecords(config.csvDelimiter(), config.csvQuote(), config.csvFilterPrintable()) : null;
        sourcePartition = Map.of(PARTITION_URL, config.urlTemplate());
        restore(context.offsetStorageReader().offset(sourcePartition));
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (fetch == null) {
            long now = clock.millis();
            if (now < nextFetchAtMs) {
                // Nothing to fetch yet.
                pause(Math.min(nextFetchAtMs - now, pauseMs));
                return Collections.emptyList();
            }
            fetch = newFetch(now);
        }
        try {
            return readPages();
        } catch (RetriableException e) {
            pause(pauseMs);
            throw auth.redact(e);
        } catch (ConnectException e) {
            throw auth.redact(e);
        }
    }

    @Override
    public void stop() {
        stopped.countDown();
    }

    /** Waits up to {@code ms}, returning early if the task is stopped. */
    private void pause(long ms) throws InterruptedException {
        stopped.await(ms, TimeUnit.MILLISECONDS);
    }

    /** Sets up the task from the offset SingleStore stored for this endpoint. */
    private void restore(Map<String, Object> offset) {
        String url = config.urlTemplate();
        if (offset == null) {
            log.info("No stored position for {}; fetching now", url);
            return;
        }
        Instant windowStart = toInstant(offset.get(OFFSET_WINDOW_START));
        Instant windowEnd = toInstant(offset.get(OFFSET_WINDOW_END));

        Instant completedAt = toInstant(offset.get(OFFSET_FETCH_COMPLETED_AT));
        if (completedAt != null) {
            lastWindowEnd = windowEnd;
            if (config.fetchMode() == FetchMode.ONCE) {
                log.info("{} was already fetched at {} and rest.fetch.mode is 'once'; not fetching it again",
                        url, completedAt);
                nextFetchAtMs = Long.MAX_VALUE;
            } else {
                nextFetchAtMs = completedAt.toEpochMilli() + config.repeatIntervalMs();
                log.info("Last fetch of {} finished at {}; next fetch at {}", url, completedAt,
                        Instant.ofEpochMilli(nextFetchAtMs));
            }
            return;
        }

        Object resumeUrl = offset.get(OFFSET_RESUME_URL);
        if (resumeUrl instanceof String) {
            Object resumeBody = offset.get(OFFSET_RESUME_BODY);
            Instant startedAt = toInstant(offset.get(OFFSET_FETCH_STARTED_AT));
            Object recordIndex = offset.get(OFFSET_RECORD_INDEX);
            RestRequest request = new RestRequest(URI.create((String) resumeUrl),
                    resumeBody instanceof String ? (String) resumeBody : null);
            fetch = new Fetch(startedAt == null ? clock.millis() : startedAt.toEpochMilli(), windowStart, windowEnd,
                    request, recordIndex instanceof Number ? ((Number) recordIndex).longValue() + 1 : 0);
            log.info("Resuming the fetch of {} with {}", url, request.url());
            return;
        }
        log.info("No finished fetch stored for {}; fetching now", url);
    }

    private Fetch newFetch(long now) {
        TimeWindow window = config.timeWindow();
        Instant windowEnd = Instant.ofEpochMilli(now).truncatedTo(ChronoUnit.SECONDS);
        Instant windowStart = lastWindowEnd != null ? lastWindowEnd : window.initialStart(windowEnd);
        URI url = URI.create(window.fillUrl(config.urlTemplate(), windowStart, windowEnd));
        String body = config.bodyTemplate() == null ? null : window.fillBody(config.bodyTemplate(), windowStart, windowEnd);
        if (config.usesTimeWindow()) {
            log.info("Starting a fetch of {} for {} to {}", config.urlTemplate(), windowStart, windowEnd);
        }
        return new Fetch(now, windowStart, windowEnd, new RestRequest(url, body), 0);
    }

    /**
     * Returns the records of the next page that has any.
     *
     * <p>Empty pages are skipped: returning no records in the middle of a fetch would end a
     * START PIPELINE ... FOREGROUND run early. After a page with records, the following pages
     * are read ahead until one has records (kept for the next poll) or the fetch ends, so the
     * page's last record can say whether the fetch is finished even when the API ends with an
     * empty page.
     */
    private List<SourceRecord> readPages() throws InterruptedException {
        Page page = pendingPage != null ? pendingPage : readPage(fetch.request());
        pendingPage = null;
        while (page.rows().isEmpty() && page.next() != null) {
            fetch = fetch.nextPage(page.next(), 0);
            if (isStopped()) {
                return Collections.emptyList();
            }
            page = readPage(fetch.request());
        }
        if (page.rows().isEmpty()) {
            finishFetch(clock.millis());
            return Collections.emptyList();
        }

        RestRequest resume = page.next();
        while (resume != null && !isStopped()) {
            Page ahead;
            try {
                ahead = readPage(resume);
            } catch (ConnectException e) {
                // Return the records already read. The next poll() requests this page again and
                // reports the error if it persists.
                log.warn("Could not read ahead {}: {}", resume.url(), auth.redact(String.valueOf(e.getMessage())));
                break;
            }
            if (!ahead.rows().isEmpty()) {
                pendingPage = ahead;
                break;
            }
            resume = ahead.next();
        }

        long now = clock.millis();
        List<SourceRecord> records = toSourceRecords(page, resume, now);
        if (resume == null) {
            finishFetch(now);
        } else {
            fetch = fetch.nextPage(resume, page.rows().size());
        }
        return records;
    }

    /** Sends one page request and finds its records and the next page's request. */
    private Page readPage(RestRequest request) throws InterruptedException {
        RestResponse response = client.send(request);
        JsonNode json = csvRecords == null ? parse(response.body(), request) : null;
        List<JsonNode> rows = csvRecords == null ? jsonRecords.extract(json) : csvRecords.parse(response.body());

        RestRequest next = paginator.next(request, response, json, rows.size());
        if (next != null) {
            next = new RestRequest(auth.strip(next.url()), next.body());
            if (next.equals(request)) {
                throw new ConnectException("Pagination did not move on: the next page request is the same "
                        + "as the current one (" + request.url() + ")");
            }
        }
        log.info("Fetched {} record(s) from {} {}", rows.size(), config.method(), request.url());
        return new Page(request, rows, next);
    }

    private boolean isStopped() {
        return stopped.getCount() == 0;
    }

    private void finishFetch(long now) {
        lastWindowEnd = fetch.windowEnd();
        fetch = null;
        if (config.fetchMode() == FetchMode.ONCE) {
            nextFetchAtMs = Long.MAX_VALUE;
            log.info("Fetch of {} finished; rest.fetch.mode is 'once', so not fetching again", config.urlTemplate());
        } else {
            nextFetchAtMs = now + config.repeatIntervalMs();
            log.info("Fetch of {} finished; next fetch at {}", config.urlTemplate(), Instant.ofEpochMilli(nextFetchAtMs));
        }
    }

    /**
     * Builds the page's records. Each offset says where to resume: this page for all but the
     * last record; the next page with records ({@code resume}) for the last one, or
     * fetch_completed_at when there is none.
     */
    private List<SourceRecord> toSourceRecords(Page page, RestRequest resume, long now) {
        List<SourceRecord> records = new ArrayList<>(page.rows().size());
        for (int i = 0; i < page.rows().size(); i++) {
            Map<String, Object> offset = new HashMap<>();
            offset.put(OFFSET_FETCH_STARTED_AT, fetch.startedAt());
            offset.put(OFFSET_RECORD_INDEX, fetch.recordIndex() + i);
            if (config.usesTimeWindow()) {
                putTime(offset, OFFSET_WINDOW_START, fetch.windowStart());
                putTime(offset, OFFSET_WINDOW_END, fetch.windowEnd());
            }
            boolean last = i == page.rows().size() - 1;
            if (!last) {
                putResume(offset, page.request());
            } else if (resume != null) {
                putResume(offset, resume);
            } else {
                offset.put(OFFSET_FETCH_COMPLETED_AT, now);
            }
            records.add(toSourceRecord(page.rows().get(i), offset, now));
        }
        return records;
    }

    private SourceRecord toSourceRecord(JsonNode row, Map<String, Object> offset, long timestamp) {
        byte[] value;
        try {
            value = MAPPER.writeValueAsBytes(row);
        } catch (JsonProcessingException e) {
            throw new ConnectException("Could not serialize a record from " + config.urlTemplate(), e);
        }
        return new SourceRecord(sourcePartition, offset, config.topic(), null,
                null, null, Schema.BYTES_SCHEMA, value, timestamp);
    }

    private JsonNode parse(byte[] body, RestRequest request) {
        try {
            JsonNode node = MAPPER.readTree(body);
            return node == null ? MissingNode.getInstance() : node;
        } catch (IOException e) {
            throw new ConnectException(
                    auth.redact("Response from " + request.url() + " is not valid JSON: " + e.getMessage()), e);
        }
    }

    private static void putResume(Map<String, Object> offset, RestRequest request) {
        offset.put(OFFSET_RESUME_URL, request.url().toString());
        if (request.body() != null) {
            offset.put(OFFSET_RESUME_BODY, request.body());
        }
    }

    private static void putTime(Map<String, Object> offset, String key, Instant time) {
        if (time != null) {
            offset.put(key, time.toEpochMilli());
        }
    }

    private static Instant toInstant(Object epochMillis) {
        return epochMillis instanceof Number ? Instant.ofEpochMilli(((Number) epochMillis).longValue()) : null;
    }
}
