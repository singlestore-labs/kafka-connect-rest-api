package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Configuration for the REST source connector.
 *
 * <p>Values come from the {@code CONFIG} and {@code CREDENTIALS} clauses of
 * {@code CREATE PIPELINE ... LOAD DATA CONNECTOR}, or from a Kafka Connect connector config.
 * Settings are checked together when the connector starts, so a bad combination fails
 * {@code CREATE PIPELINE} with a message naming the setting.
 */
public class RestSourceConnectorConfig extends AbstractConfig {

    // Request
    public static final String URL = "rest.url";
    public static final String METHOD = "rest.method";
    public static final String BODY = "rest.body";
    public static final String HEADER_PREFIX = "rest.header.";
    public static final String CONNECT_TIMEOUT_MS = "rest.connect.timeout.ms";
    public static final String REQUEST_TIMEOUT_MS = "rest.request.timeout.ms";

    // Authentication
    public static final String AUTH_TYPE = "rest.auth.type";
    public static final String AUTH_TOKEN = "rest.auth.token";
    public static final String AUTH_USERNAME = "rest.auth.username";
    public static final String AUTH_PASSWORD = "rest.auth.password";
    public static final String AUTH_HEADER_NAME = "rest.auth.header.name";
    public static final String AUTH_QUERY_PARAM = "rest.auth.query.param";

    // Response
    public static final String RESPONSE_FORMAT = "rest.response.format";
    public static final String RECORDS_PATH = "rest.records.path";
    public static final String CSV_DELIMITER = "rest.csv.delimiter";
    public static final String CSV_QUOTE = "rest.csv.quote";
    public static final String CSV_FILTER_PRINTABLE = "rest.csv.filter.printable";

    // Pagination
    public static final String PAGINATION_TYPE = "rest.pagination.type";
    public static final String PAGINATION_NEXT_URL_PATH = "rest.pagination.next.url.path";
    public static final String PAGINATION_CURSOR_PATH = "rest.pagination.cursor.path";
    public static final String PAGINATION_PARAM = "rest.pagination.param";
    public static final String PAGINATION_TARGET = "rest.pagination.target";
    public static final String PAGINATION_PAGE_SIZE = "rest.pagination.page.size";
    public static final String PAGINATION_HAS_MORE_PATH = "rest.pagination.has.more.path";

    // Schedule
    public static final String FETCH_MODE = "rest.fetch.mode";
    public static final String REPEAT_INTERVAL_MS = "rest.repeat.interval.ms";
    public static final String WINDOW_START_INITIAL = "rest.window.start.initial";
    public static final String WINDOW_FORMAT = "rest.window.format";

    public static final String TOPIC = "kafka.topic";

    public enum Method { GET, POST }

    public enum AuthType { NONE, BEARER, SSWS, RAW_HEADER, BASIC, QUERY_PARAM }

    public enum ResponseFormat { JSON, CSV }

    public enum PaginationType { NONE, LINK_HEADER, NEXT_URL, CURSOR, PAGE, OFFSET }

    /** Where cursor, page and offset pagination put their value. */
    public enum PaginationTarget { PARAMS, BODY }

    /** What the task does after it has read all of the endpoint's data. */
    public enum FetchMode {
        /** Read the data once, then stay idle. */
        ONCE,
        /** Read all of the data again every {@code rest.repeat.interval.ms}. */
        REPEAT
    }

    private static final long MAX_REPEAT_INTERVAL_MS = Duration.ofDays(365).toMillis();

    /** Headers the JDK HTTP client does not allow callers to set. */
    private static final Set<String> RESTRICTED_HEADERS =
            Set.of("connection", "content-length", "expect", "host", "upgrade");

    /** Time used to fill placeholders when checking rest.url and rest.body. */
    private static final Instant SAMPLE_TIME = Instant.parse("2026-01-01T00:00:00Z");

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
            // Request
            .define(URL, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, RestSourceConnectorConfig::validateUrl,
                    Importance.HIGH,
                    "Full http(s) URL of the endpoint, including any query string. May contain the "
                            + TimeWindow.START + " and " + TimeWindow.END + " placeholders.")
            .define(METHOD, Type.STRING, "GET", ConfigDef.CaseInsensitiveValidString.in("GET", "POST"),
                    Importance.MEDIUM, "HTTP method: GET or POST.")
            .define(BODY, Type.STRING, "", Importance.MEDIUM,
                    "JSON request body, sent with rest.method=POST. May contain the time window placeholders.")
            .define(CONNECT_TIMEOUT_MS, Type.INT, 10_000, ConfigDef.Range.atLeast(1), Importance.LOW,
                    "Maximum time to open the connection to the API.")
            .define(REQUEST_TIMEOUT_MS, Type.INT, 90_000, ConfigDef.Range.atLeast(1), Importance.LOW,
                    "Maximum time for one request, from sending it until the whole response body is read.")
            // Authentication
            .define(AUTH_TYPE, Type.STRING, "none",
                    ConfigDef.CaseInsensitiveValidString.in("none", "bearer", "ssws", "raw_header", "basic",
                            "query_param"),
                    Importance.HIGH,
                    "none, bearer (Authorization: Bearer <token>), ssws (Authorization: SSWS <token>), "
                            + "raw_header (<rest.auth.header.name>: <token>), basic (username and password), "
                            + "or query_param (?<rest.auth.query.param>=<token>).")
            .define(AUTH_TOKEN, Type.PASSWORD, null, Importance.HIGH,
                    "Token for bearer, ssws, raw_header and query_param. Put it in CREDENTIALS.")
            .define(AUTH_USERNAME, Type.PASSWORD, null, Importance.HIGH,
                    "User name for basic. Some APIs take an API key here with an empty password.")
            .define(AUTH_PASSWORD, Type.PASSWORD, null, Importance.HIGH,
                    "Password for basic. Put it in CREDENTIALS.")
            .define(AUTH_HEADER_NAME, Type.STRING, "Authorization", Importance.MEDIUM,
                    "Header name for raw_header, for example X-Api-Key.")
            .define(AUTH_QUERY_PARAM, Type.STRING, "", Importance.MEDIUM,
                    "Query parameter name for query_param, for example api_key.")
            // Response
            .define(RESPONSE_FORMAT, Type.STRING, "json", ConfigDef.CaseInsensitiveValidString.in("json", "csv"),
                    Importance.MEDIUM, "Response body format: json or csv.")
            .define(RECORDS_PATH, Type.STRING, "", RestSourceConnectorConfig::validatePath, Importance.HIGH,
                    "Dotted path to the records in a JSON response, for example 'data' or 'result.items'. "
                            + "Empty means the response root. An array yields one record per element, an "
                            + "object yields one record, and a missing or null value yields no records.")
            .define(CSV_DELIMITER, Type.STRING, ",", Importance.LOW,
                    "CSV field delimiter: one character, or 'tab'.")
            .define(CSV_QUOTE, Type.STRING, "\"", Importance.LOW, "CSV quote character.")
            .define(CSV_FILTER_PRINTABLE, Type.BOOLEAN, false, Importance.LOW,
                    "Drop every character that is not printable ASCII or whitespace before parsing CSV.")
            // Pagination
            .define(PAGINATION_TYPE, Type.STRING, "none",
                    ConfigDef.CaseInsensitiveValidString.in("none", "link_header", "next_url", "cursor", "page",
                            "offset"),
                    Importance.HIGH, "How to request the next page: none, link_header, next_url, cursor, "
                            + "page or offset.")
            .define(PAGINATION_NEXT_URL_PATH, Type.STRING, "", RestSourceConnectorConfig::validatePath,
                    Importance.MEDIUM, "next_url: dotted path to the next page's URL in the response.")
            .define(PAGINATION_CURSOR_PATH, Type.STRING, "", RestSourceConnectorConfig::validatePath,
                    Importance.MEDIUM, "cursor: dotted path to the cursor in the response.")
            .define(PAGINATION_PARAM, Type.STRING, "", Importance.MEDIUM,
                    "cursor, page, offset: name of the query parameter or body field that carries the "
                            + "cursor, page number or offset. Defaults to 'page' and 'offset'.")
            .define(PAGINATION_TARGET, Type.STRING, "params", ConfigDef.CaseInsensitiveValidString.in("params", "body"),
                    Importance.MEDIUM, "cursor, page, offset: put the value in the query string (params) "
                            + "or the JSON body (body).")
            .define(PAGINATION_PAGE_SIZE, Type.INT, null, RestSourceConnectorConfig::validatePageSize,
                    Importance.MEDIUM, "page, offset: records per page. offset steps by it; both stop "
                            + "after a page with fewer records, unless rest.pagination.has.more.path is set.")
            .define(PAGINATION_HAS_MORE_PATH, Type.STRING, "", RestSourceConnectorConfig::validatePath,
                    Importance.MEDIUM, "next_url, cursor, page, offset: dotted path to a boolean in the "
                            + "response; pagination stops when it is false or missing.")
            // Schedule
            .define(FETCH_MODE, Type.STRING, "once", ConfigDef.CaseInsensitiveValidString.in("once", "repeat"),
                    Importance.HIGH,
                    "'once' reads the data one time and then stays idle. "
                            + "'repeat' reads all of the data again every rest.repeat.interval.ms.")
            .define(REPEAT_INTERVAL_MS, Type.LONG, Duration.ofHours(1).toMillis(),
                    ConfigDef.Range.between(1_000L, MAX_REPEAT_INTERVAL_MS), Importance.MEDIUM,
                    "With rest.fetch.mode=repeat: time to wait after one full read finishes before the next "
                            + "one starts.")
            .define(WINDOW_START_INITIAL, Type.STRING, "", Importance.MEDIUM,
                    "Value of " + TimeWindow.START + " for the first fetch: an ISO-8601 time such as "
                            + "2026-01-01T00:00:00Z, or a duration before the first fetch such as P7D or PT6H.")
            .define(WINDOW_FORMAT, Type.STRING, "iso", Importance.MEDIUM,
                    "How the time window placeholders are written: iso (2026-01-01T00:00:00Z), "
                            + "epoch_seconds, epoch_millis, or a pattern such as yyyy-MM-dd (UTC).")
            .define(TOPIC, Type.STRING, "rest-api", new ConfigDef.NonEmptyString(), Importance.LOW,
                    "Topic name set on every record. SingleStore only uses it as a label.");

    private final TimeWindow timeWindow;

    public RestSourceConnectorConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);
        this.timeWindow = createTimeWindow();
        validateRequest();
        validateAuth();
        validatePagination();
        validateCsv();
    }

    public static ConfigDef configDef() {
        return CONFIG_DEF;
    }

    // Request

    /** rest.url as configured, possibly with placeholders. */
    public String urlTemplate() {
        return getString(URL);
    }

    public Method method() {
        return Method.valueOf(upper(METHOD));
    }

    /** rest.body as configured, possibly with placeholders, or null when empty. */
    public String bodyTemplate() {
        String body = getString(BODY);
        return body.isEmpty() ? null : body;
    }

    /** Static request headers from the rest.header.* settings. */
    public Map<String, String> headers() {
        Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        originalsWithPrefix(HEADER_PREFIX).forEach((name, value) -> headers.put(name, String.valueOf(value).trim()));
        return new LinkedHashMap<>(headers);
    }

    public Duration connectTimeout() {
        return Duration.ofMillis(getInt(CONNECT_TIMEOUT_MS));
    }

    public Duration requestTimeout() {
        return Duration.ofMillis(getInt(REQUEST_TIMEOUT_MS));
    }

    // Authentication

    public AuthType authType() {
        return AuthType.valueOf(upper(AUTH_TYPE));
    }

    public String authToken() {
        return secret(AUTH_TOKEN);
    }

    public String authUsername() {
        return secret(AUTH_USERNAME);
    }

    public String authPassword() {
        return secret(AUTH_PASSWORD);
    }

    public String authHeaderName() {
        return getString(AUTH_HEADER_NAME);
    }

    public String authQueryParam() {
        return getString(AUTH_QUERY_PARAM);
    }

    // Response

    public ResponseFormat responseFormat() {
        return ResponseFormat.valueOf(upper(RESPONSE_FORMAT));
    }

    public String recordsPath() {
        return getString(RECORDS_PATH);
    }

    public char csvDelimiter() {
        String delimiter = getString(CSV_DELIMITER);
        return delimiter.equalsIgnoreCase("tab") ? '\t' : delimiter.charAt(0);
    }

    public char csvQuote() {
        return getString(CSV_QUOTE).charAt(0);
    }

    public boolean csvFilterPrintable() {
        return getBoolean(CSV_FILTER_PRINTABLE);
    }

    // Pagination

    public PaginationType paginationType() {
        return PaginationType.valueOf(upper(PAGINATION_TYPE));
    }

    public String paginationNextUrlPath() {
        return getString(PAGINATION_NEXT_URL_PATH);
    }

    public String paginationCursorPath() {
        return getString(PAGINATION_CURSOR_PATH);
    }

    /** The pagination parameter, with the defaults 'page' and 'offset' filled in. */
    public String paginationParam() {
        String param = getString(PAGINATION_PARAM);
        if (!param.isEmpty()) {
            return param;
        }
        switch (paginationType()) {
            case PAGE:
                return "page";
            case OFFSET:
                return "offset";
            default:
                return "";
        }
    }

    public PaginationTarget paginationTarget() {
        return PaginationTarget.valueOf(upper(PAGINATION_TARGET));
    }

    /** Records per page, or null when not set. */
    public Integer paginationPageSize() {
        return getInt(PAGINATION_PAGE_SIZE);
    }

    public String paginationHasMorePath() {
        return getString(PAGINATION_HAS_MORE_PATH);
    }

    // Schedule

    public FetchMode fetchMode() {
        return FetchMode.valueOf(upper(FETCH_MODE));
    }

    public long repeatIntervalMs() {
        return getLong(REPEAT_INTERVAL_MS);
    }

    public TimeWindow timeWindow() {
        return timeWindow;
    }

    /** True when rest.url or rest.body uses a time window placeholder. */
    public boolean usesTimeWindow() {
        return TimeWindow.usesWindow(urlTemplate()) || TimeWindow.usesWindow(getString(BODY));
    }

    public String topic() {
        return getString(TOPIC);
    }

    // Validation of settings that depend on each other

    private TimeWindow createTimeWindow() {
        try {
            new TimeWindow(getString(WINDOW_FORMAT), "");
        } catch (IllegalArgumentException e) {
            throw new ConfigException(WINDOW_FORMAT, getString(WINDOW_FORMAT), e.getMessage());
        }
        try {
            TimeWindow window = new TimeWindow(getString(WINDOW_FORMAT), getString(WINDOW_START_INITIAL));
            boolean usesStart = urlTemplate().contains(TimeWindow.START) || getString(BODY).contains(TimeWindow.START);
            if (usesStart && getString(WINDOW_START_INITIAL).isEmpty()) {
                throw new IllegalArgumentException(
                        "Required because rest.url or rest.body uses " + TimeWindow.START);
            }
            return window;
        } catch (IllegalArgumentException e) {
            throw new ConfigException(WINDOW_START_INITIAL, getString(WINDOW_START_INITIAL), e.getMessage());
        }
    }

    private void validateRequest() {
        String body = getString(BODY);
        if (!body.isEmpty()) {
            if (method() != Method.POST) {
                throw new ConfigException(BODY, body, "A request body needs rest.method=POST");
            }
            String sample = timeWindow.fillBody(body, SAMPLE_TIME, SAMPLE_TIME);
            try {
                MAPPER.readTree(sample);
            } catch (JsonProcessingException e) {
                throw new ConfigException(BODY, body, "Not valid JSON (placeholders filled in: " + sample + "): "
                        + e.getOriginalMessage());
            }
        }
        headers().forEach((name, value) -> validateHeader(HEADER_PREFIX + name, name, value));
    }

    private void validateAuth() {
        AuthType type = authType();
        if (type == AuthType.NONE) {
            return;
        }
        if (type == AuthType.BASIC) {
            if (authUsername().isEmpty()) {
                throw new ConfigException(AUTH_USERNAME, "[hidden]", "Required for rest.auth.type=basic");
            }
        } else if (authToken().isEmpty()) {
            throw new ConfigException(AUTH_TOKEN, "[hidden]", "Required for rest.auth.type=" + type.name().toLowerCase(Locale.ROOT));
        }

        String authHeader = null;
        if (type == AuthType.RAW_HEADER) {
            authHeader = authHeaderName();
            validateHeaderName(AUTH_HEADER_NAME, authHeader);
        } else if (type != AuthType.QUERY_PARAM) {
            authHeader = "Authorization";
        }
        RequestAuth.from(this).headers().forEach((name, value) ->
                validateHeader(type == AuthType.BASIC ? AUTH_USERNAME : AUTH_TOKEN, name, value));
        if (authHeader != null) {
            for (String name : headers().keySet()) {
                if (name.equalsIgnoreCase(authHeader)) {
                    throw new ConfigException(HEADER_PREFIX + name, "[hidden]",
                            "Conflicts with the " + authHeader + " header set by rest.auth.type");
                }
            }
        }

        if (type == AuthType.QUERY_PARAM) {
            String param = authQueryParam();
            if (param.isEmpty()) {
                throw new ConfigException(AUTH_QUERY_PARAM, param, "Required for rest.auth.type=query_param");
            }
            if (Urls.getQueryParam(sampleUrl(), param) != null) {
                throw new ConfigException(URL, urlTemplate(), "Remove '" + param
                        + "' from rest.url; rest.auth.type=query_param adds it from rest.auth.token");
            }
        }
    }

    private void validatePagination() {
        PaginationType type = paginationType();
        boolean hasMore = !paginationHasMorePath().isEmpty();
        if (hasMore && (type == PaginationType.NONE || type == PaginationType.LINK_HEADER)) {
            throw new ConfigException(PAGINATION_HAS_MORE_PATH, paginationHasMorePath(),
                    "Only used with next_url, cursor, page and offset pagination");
        }

        switch (type) {
            case NEXT_URL:
                require(PAGINATION_NEXT_URL_PATH, "next_url");
                break;
            case CURSOR:
                require(PAGINATION_CURSOR_PATH, "cursor");
                require(PAGINATION_PARAM, "cursor");
                validateTarget();
                break;
            case PAGE:
                if (paginationPageSize() == null && !hasMore) {
                    throw new ConfigException(PAGINATION_PAGE_SIZE, null,
                            "page pagination needs rest.pagination.page.size or rest.pagination.has.more.path");
                }
                validateTarget();
                requireStartValue();
                break;
            case OFFSET:
                if (paginationPageSize() == null) {
                    throw new ConfigException(PAGINATION_PAGE_SIZE, null, "Required for offset pagination");
                }
                validateTarget();
                requireStartValue();
                break;
            default:
                break;
        }
    }

    /** Body targets need a POST with a JSON object body. */
    private void validateTarget() {
        if (paginationTarget() != PaginationTarget.BODY) {
            return;
        }
        if (method() != Method.POST) {
            throw new ConfigException(PAGINATION_TARGET, "body", "Needs rest.method=POST");
        }
        JsonNode body = sampleBody();
        if (body != null && !body.isObject()) {
            throw new ConfigException(BODY, getString(BODY), "Must be a JSON object when rest.pagination.target=body");
        }
    }

    /** Page and offset pagination count up from the value in the first request, so it must be there. */
    private void requireStartValue() {
        String param = paginationParam();
        if (paginationTarget() == PaginationTarget.PARAMS) {
            String value = Urls.getQueryParam(sampleUrl(), param);
            if (value == null || !value.matches("-?\\d+")) {
                throw new ConfigException(URL, urlTemplate(), "Add the first " + paginationType().name().toLowerCase(Locale.ROOT)
                        + " to the query string, for example " + param + "=" + (paginationType() == PaginationType.PAGE ? 1 : 0));
            }
        } else {
            JsonNode body = sampleBody();
            if (body == null || !body.path(param).canConvertToLong()) {
                throw new ConfigException(BODY, getString(BODY), "Add the first "
                        + paginationType().name().toLowerCase(Locale.ROOT) + " as the number field '" + param + "'");
            }
        }
    }

    private void validateCsv() {
        if (responseFormat() != ResponseFormat.CSV) {
            return;
        }
        String delimiter = getString(CSV_DELIMITER);
        if (delimiter.length() != 1 && !delimiter.equalsIgnoreCase("tab")) {
            throw new ConfigException(CSV_DELIMITER, delimiter, "Must be one character or 'tab'");
        }
        String quote = getString(CSV_QUOTE);
        if (quote.length() != 1) {
            throw new ConfigException(CSV_QUOTE, quote, "Must be one character");
        }
        if (csvQuote() == csvDelimiter()) {
            throw new ConfigException(CSV_QUOTE, quote, "Must differ from rest.csv.delimiter");
        }
        if (!recordsPath().isEmpty()) {
            throw new ConfigException(RECORDS_PATH, recordsPath(), "Not used with rest.response.format=csv");
        }
        PaginationType type = paginationType();
        if (type == PaginationType.NEXT_URL || type == PaginationType.CURSOR || !paginationHasMorePath().isEmpty()) {
            throw new ConfigException(RESPONSE_FORMAT, "csv",
                    "CSV responses work with none, link_header, page or offset pagination, without "
                            + "rest.pagination.has.more.path");
        }
    }

    private void require(String key, String paginationType) {
        if (getString(key).isEmpty()) {
            throw new ConfigException(key, "", "Required for " + paginationType + " pagination");
        }
    }

    private URI sampleUrl() {
        return URI.create(timeWindow.fillUrl(urlTemplate(), SAMPLE_TIME, SAMPLE_TIME));
    }

    /** rest.body with sample placeholder values, or null when there is no body. */
    private JsonNode sampleBody() {
        String body = getString(BODY);
        if (body.isEmpty()) {
            return null;
        }
        try {
            return MAPPER.readTree(timeWindow.fillBody(body, SAMPLE_TIME, SAMPLE_TIME));
        } catch (IOException e) {
            throw new ConfigException(BODY, body, "Not valid JSON");
        }
    }

    private String upper(String key) {
        return getString(key).toUpperCase(Locale.ROOT);
    }

    private String secret(String key) {
        Password password = getPassword(key);
        return password == null ? "" : password.value();
    }

    /** Checks a header the way the JDK HTTP client will when the request is built. */
    private static void validateHeader(String key, String name, String value) {
        validateHeaderName(key, name);
        try {
            HttpRequest.newBuilder(URI.create("http://localhost/")).header(name, value);
        } catch (IllegalArgumentException e) {
            throw new ConfigException(key, "[hidden]", "Not a valid HTTP header value (control or non-Latin-1 characters?)");
        }
    }

    private static void validateHeaderName(String key, String name) {
        if (name.isEmpty() || !name.chars().allMatch(c -> c < 127 && (Character.isLetterOrDigit(c)
                || "!#$%&'*+-.^_`|~".indexOf(c) >= 0))) {
            throw new ConfigException(key, name, "Not a valid HTTP header name");
        }
        if (RESTRICTED_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
            throw new ConfigException(key, name, "This header is set by the HTTP client and cannot be configured");
        }
    }

    private static void validateUrl(String name, Object value) {
        String text = (String) value;
        try {
            TimeWindow.checkPlaceholders(text);
        } catch (IllegalArgumentException e) {
            throw new ConfigException(name, value, e.getMessage());
        }
        URI uri;
        try {
            uri = new URI(text.replace(TimeWindow.START, "0").replace(TimeWindow.END, "0"));
        } catch (Exception e) {
            throw new ConfigException(name, value, "Not a valid URL: " + e.getMessage());
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("http") && !scheme.equals("https")) {
            throw new ConfigException(name, value, "URL must start with http:// or https://");
        }
        if (uri.getHost() == null) {
            throw new ConfigException(name, value, "URL must include a host name");
        }
    }

    private static void validatePath(String name, Object value) {
        String path = (String) value;
        if (path.isEmpty()) {
            return;
        }
        for (String key : path.split("\\.", -1)) {
            if (key.isEmpty()) {
                throw new ConfigException(name, value,
                        "Path keys must be separated by single dots, for example 'data.items'");
            }
        }
    }

    private static void validatePageSize(String name, Object value) {
        if (value != null && (Integer) value < 1) {
            throw new ConfigException(name, value, "Must be at least 1");
        }
    }
}
