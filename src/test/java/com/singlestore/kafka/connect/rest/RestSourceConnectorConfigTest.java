package com.singlestore.kafka.connect.rest;

import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.AuthType;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.FetchMode;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.Method;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.PaginationTarget;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.PaginationType;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.ResponseFormat;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestSourceConnectorConfigTest {

    private static final String URL = "https://api.example.com/v1/items";

    @Test
    void usesDefaultsForOptionalSettings() {
        RestSourceConnectorConfig config = config();

        assertEquals(URL, config.urlTemplate());
        assertEquals(Method.GET, config.method());
        assertNull(config.bodyTemplate());
        assertEquals(Map.of(), config.headers());
        assertEquals(AuthType.NONE, config.authType());
        assertEquals(ResponseFormat.JSON, config.responseFormat());
        assertTrue(config.recordsPath().isRoot());
        assertEquals(PaginationType.NONE, config.paginationType());
        assertEquals(FetchMode.ONCE, config.fetchMode());
        assertEquals(3_600_000L, config.repeatIntervalMs());
        assertEquals(Duration.ofSeconds(10), config.connectTimeout());
        assertEquals(Duration.ofSeconds(90), config.requestTimeout());
        assertEquals("rest-api", config.topic());
        assertFalse(config.usesTimeWindow());
    }

    @Test
    void ignoresSettingsMeantForSingleStore() {
        assertEquals(FetchMode.ONCE, config("tasks.max", "4", "output.value.field", "",
                "connector.class", "RestSourceConnector").fetchMode());
    }

    @Test
    void requiresUrl() {
        assertThrows(ConfigException.class, () -> new RestSourceConnectorConfig(Map.of()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "api.example.com/items", "ftp://api.example.com/items", "http://", "https://bad host/x"})
    void rejectsInvalidUrls(String url) {
        assertThrows(ConfigException.class, () -> new RestSourceConnectorConfig(Map.of("rest.url", url)));
    }

    @Test
    void rejectsUnknownFetchMode() {
        assertThrows(ConfigException.class, () -> config("rest.fetch.mode", "daily"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"999", "not-a-number", "31536000001"})
    void rejectsInvalidRepeatInterval(String interval) {
        assertThrows(ConfigException.class, () -> config("rest.repeat.interval.ms", interval));
    }

    @ParameterizedTest
    @ValueSource(strings = {".data", "data.", "data..items"})
    void rejectsMalformedPaths(String path) {
        assertThrows(ConfigException.class, () -> config("rest.records.path", path));
        assertThrows(ConfigException.class, () -> config("rest.pagination.type", "next_url",
                "rest.pagination.next.url.path", path));
    }

    // Request

    @Test
    void readsPostBodyAndHeaders() {
        RestSourceConnectorConfig config = config("rest.method", "post", "rest.body", "{\"page\": 1}",
                "rest.header.Accept", "application/vnd.github+json", "rest.header.X-Api-Version", " 2 ");

        assertEquals(Method.POST, config.method());
        assertEquals("{\"page\": 1}", config.bodyTemplate());
        assertEquals(Map.of("Accept", "application/vnd.github+json", "X-Api-Version", "2"), config.headers());
    }

    @Test
    void rejectsABodyWithGet() {
        assertError("rest.body", "rest.body", "{\"a\": 1}");
    }

    @Test
    void rejectsABodyThatIsNotJson() {
        assertError("rest.body", "rest.method", "POST", "rest.body", "{page: 1");
    }

    @Test
    void rejectsHeaderValuesTheHttpClientWouldReject() {
        assertError("rest.header.X-Key", "rest.header.X-Key", "a\u0001b");
        assertError("rest.auth.token", "rest.auth.type", "bearer", "rest.auth.token", "abc\ndef");
    }

    @Test
    void bodyMayContainBracesThatAreNotPlaceholders() {
        config("rest.method", "POST", "rest.body", "{\"msg\": \"Hello {name}\", \"q\": \"{viewer{login}}\"}");
    }

    @ParameterizedTest
    @ValueSource(strings = {"Host", "content-length", "Bad Header", "X:Y"})
    void rejectsHeadersThatCannotBeSet(String name) {
        assertThrows(ConfigException.class, () -> config("rest.header." + name, "x"));
    }

    // Authentication

    @Test
    void readsAuthSettings() {
        RestSourceConnectorConfig config = config("rest.auth.type", "RAW_HEADER", "rest.auth.token", "t",
                "rest.auth.header.name", "X-Api-Key");

        assertEquals(AuthType.RAW_HEADER, config.authType());
        assertEquals("t", config.authToken());
        assertEquals("X-Api-Key", config.authHeaderName());
    }

    @ParameterizedTest
    @ValueSource(strings = {"bearer", "ssws", "raw_header"})
    void tokenAuthNeedsAToken(String type) {
        assertError("rest.auth.token", "rest.auth.type", type);
    }

    @Test
    void basicAuthNeedsAUserName() {
        assertError("rest.auth.username", "rest.auth.type", "basic", "rest.auth.password", "p");
    }

    @Test
    void queryParamAuthNeedsANameThatIsNotAlreadyInTheUrl() {
        assertError("rest.auth.query.param", "rest.auth.type", "query_param", "rest.auth.token", "t");
        assertError("rest.url", "rest.url", URL + "?api_key=k", "rest.auth.type", "query_param",
                "rest.auth.token", "t", "rest.auth.query.param", "api_key");
    }

    @Test
    void rejectsAHeaderThatAuthAlsoSets() {
        assertError("rest.header.Authorization", "rest.auth.type", "bearer", "rest.auth.token", "t",
                "rest.header.Authorization", "x");
    }

    @Test
    void errorsDoNotShowSecrets() {
        ConfigException e = assertThrows(ConfigException.class, () -> config("rest.auth.type", "bearer",
                "rest.auth.token", "s3cr3t", "rest.header.authorization", "s3cr3t"));

        assertFalse(e.getMessage().contains("s3cr3t"), e.getMessage());
    }

    // Pagination

    @Test
    void paginationParamHasDefaultsForPageAndOffset() {
        assertEquals("page", config("rest.url", URL + "?page=1", "rest.pagination.type", "page",
                "rest.pagination.page.size", "10").paginationParam());
        assertEquals("offset", config("rest.url", URL + "?offset=0", "rest.pagination.type", "offset",
                "rest.pagination.page.size", "10").paginationParam());
        assertEquals(PaginationTarget.PARAMS, config().paginationTarget());
    }

    @Test
    void nextUrlNeedsAPath() {
        assertError("rest.pagination.next.url.path", "rest.pagination.type", "next_url");
    }

    @Test
    void cursorNeedsAPathAndAParam() {
        assertError("rest.pagination.cursor.path", "rest.pagination.type", "cursor", "rest.pagination.param", "after");
        assertError("rest.pagination.param", "rest.pagination.type", "cursor", "rest.pagination.cursor.path", "next");
    }

    @Test
    void pageNeedsAPageSizeOrHasMoreAndAFirstPage() {
        assertError("rest.pagination.page.size", "rest.url", URL + "?page=1", "rest.pagination.type", "page");
        assertError("rest.url", "rest.pagination.type", "page", "rest.pagination.page.size", "10");
        config("rest.url", URL + "?page=1", "rest.pagination.type", "page", "rest.pagination.has.more.path", "more");
    }

    @Test
    void offsetNeedsAPageSizeAndAFirstOffset() {
        assertError("rest.pagination.page.size", "rest.url", URL + "?offset=0", "rest.pagination.type", "offset");
        assertError("rest.url", "rest.url", URL + "?offset=x", "rest.pagination.type", "offset",
                "rest.pagination.page.size", "10");
    }

    @Test
    void bodyTargetNeedsAPostWithTheFieldInTheBody() {
        assertError("rest.pagination.target", "rest.url", URL + "?page=1", "rest.pagination.type", "page",
                "rest.pagination.page.size", "10", "rest.pagination.target", "body");
        assertError("rest.body", "rest.method", "POST", "rest.body", "{\"size\": 10}", "rest.pagination.type", "page",
                "rest.pagination.page.size", "10", "rest.pagination.target", "body");
        assertError("rest.body", "rest.method", "POST", "rest.body", "[1]", "rest.pagination.type", "cursor",
                "rest.pagination.cursor.path", "next", "rest.pagination.param", "c", "rest.pagination.target", "body");
        config("rest.method", "POST", "rest.body", "{\"page\": 1}", "rest.pagination.type", "page",
                "rest.pagination.page.size", "10", "rest.pagination.target", "body");
    }

    @Test
    void hasMoreOnlyAppliesToPaginationThatReadsTheBody() {
        assertError("rest.pagination.has.more.path", "rest.pagination.type", "link_header",
                "rest.pagination.has.more.path", "more");
    }

    // CSV

    @Test
    void readsCsvSettings() {
        RestSourceConnectorConfig config = config("rest.response.format", "csv", "rest.csv.delimiter", "tab",
                "rest.csv.quote", "'", "rest.csv.filter.printable", "true");

        assertEquals(ResponseFormat.CSV, config.responseFormat());
        assertEquals('\t', config.csvDelimiter());
        assertEquals('\'', config.csvQuote());
        assertTrue(config.csvFilterPrintable());
    }

    @Test
    void rejectsCsvSettingsThatCannotWork() {
        assertError("rest.csv.delimiter", "rest.response.format", "csv", "rest.csv.delimiter", ";;");
        assertError("rest.csv.quote", "rest.response.format", "csv", "rest.csv.quote", ",");
        assertError("rest.records.path", "rest.response.format", "csv", "rest.records.path", "data");
        assertError("rest.response.format", "rest.response.format", "csv", "rest.pagination.type", "cursor",
                "rest.pagination.cursor.path", "next", "rest.pagination.param", "c");
    }

    // Time window

    @Test
    void readsTimeWindowSettings() {
        RestSourceConnectorConfig config = config("rest.url", URL + "?since={window_start}&until={window_end}",
                "rest.window.start.initial", "P7D", "rest.window.format", "epoch_seconds");

        assertTrue(config.usesTimeWindow());
        assertEquals("1767225600", config.timeWindow().format(java.time.Instant.parse("2026-01-01T00:00:00Z")));
    }

    @Test
    void windowStartNeedsAnInitialValue() {
        assertError("rest.window.start.initial", "rest.url", URL + "?since={window_start}");
        config("rest.url", URL + "?until={window_end}");
    }

    @Test
    void rejectsBadTimeWindowSettings() {
        assertError("rest.url", "rest.url", URL + "?since={since}");
        assertError("rest.window.format", "rest.window.format", "bbbb");
        assertError("rest.window.start.initial", "rest.window.start.initial", "last week");
        // An iso time unquoted in a JSON body is not valid JSON.
        assertError("rest.body", "rest.method", "POST", "rest.body", "{\"from\": {window_end}}");
        config("rest.method", "POST", "rest.body", "{\"from\": {window_end}}", "rest.window.format", "epoch_millis");
    }

    private static RestSourceConnectorConfig config(String... settings) {
        Map<String, String> props = new HashMap<>();
        props.put("rest.url", URL);
        for (int i = 0; i < settings.length; i += 2) {
            props.put(settings[i], settings[i + 1]);
        }
        return new RestSourceConnectorConfig(props);
    }

    /** Asserts that the settings fail validation with an error that names {@code key}. */
    private static void assertError(String key, String... settings) {
        ConfigException e = assertThrows(ConfigException.class, () -> config(settings));
        assertTrue(e.getMessage().contains(key), "expected an error about " + key + ", got: " + e.getMessage());
    }
}
