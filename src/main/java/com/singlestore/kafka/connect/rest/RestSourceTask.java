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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Reads the configured endpoint and emits one {@link SourceRecord} per record.
 *
 * <p>A <em>fetch</em> reads all of the endpoint's data, page by page. Each poll() returns one
 * page with records, so each such page is one SingleStore batch, or an empty list when idle or
 * when a fetch finishes on an empty page. Empty pages in the middle of a fetch are skipped. With
 * {@link RestSourceConnectorConfig#FETCH_MODE rest.fetch.mode} set to {@code once}, the task
 * fetches one time and then stays idle. With {@code repeat} it fetches again
 * {@link RestSourceConnectorConfig#REPEAT_INTERVAL_MS rest.repeat.interval.ms} after the previous
 * fetch finished.
 *
 * <p>Each record's value is the record serialized as JSON bytes.
 *
 * <p>Offsets: the source partition is keyed by the endpoint's
 * {@link RestSourceConnectorConfig#URL rest.url}. Every record carries {@code fetch_started_at},
 * which identifies its fetch, its {@code record_index} within the fetch, and
 * {@code window_start}/{@code window_end} when the time window placeholders are used. It also says
 * where to resume: {@code resume_url} (and {@code resume_body} for POST) is the next page's
 * request, or {@code fetch_completed_at} when there is no next page. SingleStore stores the offset
 * of the last record in each successful batch, so a restarted task continues with the next page,
 * or knows that the fetch finished and when the next one is due. A fetch that returns no records
 * stores nothing, so after a restart the task fetches again.
 */
public class RestSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(RestSourceTask.class);

    static final String PARTITION_URL = "url";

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

    /** A fetch in progress: its window, the request for its next page, and how many records it has emitted. */
    private final class Fetch {
        private final long startedAt;
        private final Instant windowStart;
        private final Instant windowEnd;
        private RestRequest request;
        private long recordIndex;

        Fetch(long now) {
            this.startedAt = now;
            if (!config.usesTimeWindow()) {
                this.windowStart = null;
                this.windowEnd = null;
                this.request = new RestRequest(URI.create(config.urlTemplate()), config.bodyTemplate());
            } else {
                TimeWindow window = config.timeWindow();
                this.windowEnd = Instant.ofEpochMilli(now).truncatedTo(ChronoUnit.SECONDS);
                this.windowStart = lastWindowEnd != null ? lastWindowEnd : window.initialStart(windowEnd);
                URI url = URI.create(window.fillUrl(config.urlTemplate(), windowStart, windowEnd));
                String body = config.bodyTemplate() == null ? null : window.fillBody(config.bodyTemplate(), windowStart, windowEnd);
                log.info("Starting a fetch of {} for {} to {}", config.urlTemplate(), windowStart, windowEnd);
                this.request = new RestRequest(url, body);
            }
            this.recordIndex = 0;
        }

        Fetch(SourceOffset offset) {
            this.startedAt = offset.fetchStartedAt() != null ? offset.fetchStartedAt() : clock.millis();
            this.windowStart = offset.windowStart();
            this.windowEnd = offset.windowEnd();
            this.request = offset.resume();
            this.recordIndex = offset.recordIndex() != null ? offset.recordIndex() + 1 : 0;
        }

        boolean isDone() {
            return request == null;
        }

        /** Sends the current page request, builds its records, and advances to the next page. */
        List<SourceRecord> nextPage() throws InterruptedException {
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

            long now = clock.millis();
            Instant completedAt = next == null ? Instant.ofEpochMilli(now) : null;
            List<SourceRecord> records = new ArrayList<>(rows.size());
            for (int i = 0; i < rows.size(); i++) {
                SourceOffset offset = new SourceOffset(
                        startedAt, recordIndex + i, windowStart, windowEnd, next, completedAt);
                records.add(toSourceRecord(rows.get(i), offset.toMap(), now));
            }
            request = next;
            recordIndex += rows.size();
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
        restore(SourceOffset.fromMap(context.offsetStorageReader().offset(sourcePartition)));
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
            fetch = new Fetch(now);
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
    private void restore(SourceOffset offset) {
        String url = config.urlTemplate();
        if (offset == null) {
            log.info("No stored position for {}; fetching now", url);
            return;
        }
        if (offset.fetchCompletedAt() != null) {
            lastWindowEnd = offset.windowEnd();
            if (config.fetchMode() == FetchMode.ONCE) {
                log.info("{} was already fetched at {} and {} is 'once'; not fetching it again",
                        url, offset.fetchCompletedAt(), RestSourceConnectorConfig.FETCH_MODE);
                nextFetchAtMs = Long.MAX_VALUE;
            } else {
                nextFetchAtMs = offset.fetchCompletedAt().toEpochMilli() + config.repeatIntervalMs();
                log.info("Last fetch of {} finished at {}; next fetch at {}", url, offset.fetchCompletedAt(),
                        Instant.ofEpochMilli(nextFetchAtMs));
            }
            return;
        }
        if (offset.resume() != null) {
            fetch = new Fetch(offset);
            log.info("Resuming the fetch of {} with {}", url, offset.resume().url());
            return;
        }
        log.info("No finished fetch stored for {}; fetching now", url);
    }

    /**
     * Returns the records of the next page that has any.
     *
     * <p>Empty pages are skipped: returning no records in the middle of a fetch would end a
     * START PIPELINE ... FOREGROUND run early.
     */
    private List<SourceRecord> readPages() throws InterruptedException {
        long deadline = clock.millis() + config.pollTimeoutMs();
        while (true) {
            List<SourceRecord> records = fetch.nextPage();
            if (fetch.isDone()) {
                finishFetch(clock.millis());
                return records;
            }
            if (!records.isEmpty() || isStopped() || clock.millis() >= deadline) {
                return records;
            }
        }
    }

    private boolean isStopped() {
        return stopped.getCount() == 0;
    }

    private void finishFetch(long now) {
        lastWindowEnd = fetch.windowEnd;
        fetch = null;
        if (config.fetchMode() == FetchMode.ONCE) {
            nextFetchAtMs = Long.MAX_VALUE;
            log.info("Fetch of {} finished; {} is 'once', so not fetching again",
                    config.urlTemplate(), RestSourceConnectorConfig.FETCH_MODE);
        } else {
            nextFetchAtMs = now + config.repeatIntervalMs();
            log.info("Fetch of {} finished; next fetch at {}", config.urlTemplate(), Instant.ofEpochMilli(nextFetchAtMs));
        }
    }
}
