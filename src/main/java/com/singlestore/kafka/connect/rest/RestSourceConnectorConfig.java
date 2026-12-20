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

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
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
    public static final String POLL_TIMEOUT_MS = "rest.poll.timeout.ms";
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
        /** Read all of the data again every {@link RestSourceConnectorConfig#REPEAT_INTERVAL_MS}. */
        REPEAT
    }

    private static final long MAX_REPEAT_INTERVAL_MS = Duration.ofDays(365).toMillis();

    /** Headers the JDK HTTP client does not allow callers to set. */
    private static final Set<String> RESTRICTED_HEADERS =
            Set.of("connection", "content-length", "expect", "host", "upgrade");

    /** Time used to fill placeholders when checking {@link #URL} and {@link #BODY}. */
    private static final Instant SAMPLE_TIME = Instant.parse("2026-01-01T00:00:00Z");

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
            // Request
            .define(URL, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, RestSourceConnectorConfig::validateUrl,
                    Importance.HIGH,
                    "Full http(s) URL of the endpoint, including any query string. May contain the "
                            + TimeWindow.START + " and " + TimeWindow.END + " placeholders.")
            .define(METHOD, Type.STRING, "GET", enumValues(Method.class),
                    Importance.MEDIUM, "HTTP method: GET or POST.")
            .define(BODY, Type.STRING, "", Importance.MEDIUM,
                    "JSON request body, sent with rest.method=POST. May contain the time window placeholders.")
            .define(CONNECT_TIMEOUT_MS, Type.INT, 10_000, ConfigDef.Range.atLeast(1), Importance.LOW,
                    "Maximum time to open the connection to the API.")
            .define(REQUEST_TIMEOUT_MS, Type.INT, 90_000, ConfigDef.Range.atLeast(1), Importance.LOW,
                    "Maximum time for one request, from sending it until the whole response body is read.")
            // Authentication
            .define(AUTH_TYPE, Type.STRING, "none", enumValues(AuthType.class),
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
            .define(RESPONSE_FORMAT, Type.STRING, "json", enumValues(ResponseFormat.class),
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
            .define(PAGINATION_TYPE, Type.STRING, "none", enumValues(PaginationType.class),
                    Importance.HIGH, "How to request the next page: none, link_header, next_url, cursor, "
                            + "page or offset.")
            .define(PAGINATION_NEXT_URL_PATH, Type.STRING, "", RestSourceConnectorConfig::validatePath,
                    Importance.MEDIUM, "next_url: dotted path to the next page's URL in the response.")
            .define(PAGINATION_CURSOR_PATH, Type.STRING, "", RestSourceConnectorConfig::validatePath,
                    Importance.MEDIUM, "cursor: dotted path to the cursor in the response.")
            .define(PAGINATION_PARAM, Type.STRING, "", Importance.MEDIUM,
                    "cursor, page, offset: name of the query parameter or body field that carries the "
                            + "cursor, page number or offset. Defaults to 'page' and 'offset'.")
            .define(PAGINATION_TARGET, Type.STRING, "params", enumValues(PaginationTarget.class),
                    Importance.MEDIUM, "cursor, page, offset: put the value in the query string (params) "
                            + "or the JSON body (body).")
            .define(PAGINATION_PAGE_SIZE, Type.INT, null, RestSourceConnectorConfig::validatePageSize,
                    Importance.MEDIUM, "page, offset: records per page. offset steps by it; both stop "
                            + "after a page with fewer records, unless rest.pagination.has.more.path is set.")
            .define(PAGINATION_HAS_MORE_PATH, Type.STRING, "", RestSourceConnectorConfig::validatePath,
                    Importance.MEDIUM, "next_url, cursor, page, offset: dotted path to a boolean in the "
                            + "response; pagination stops when it is false or missing.")
            // Schedule
            .define(FETCH_MODE, Type.STRING, "once", enumValues(FetchMode.class),
                    Importance.HIGH,
                    "'once' reads the data one time and then stays idle. "
                            + "'repeat' reads all of the data again every rest.repeat.interval.ms.")
            .define(REPEAT_INTERVAL_MS, Type.LONG, Duration.ofHours(1).toMillis(),
                    ConfigDef.Range.between(1_000L, MAX_REPEAT_INTERVAL_MS), Importance.MEDIUM,
                    "With rest.fetch.mode=repeat: time to wait after one full read finishes before the next "
                            + "one starts.")
            .define(POLL_TIMEOUT_MS, Type.INT, 60_000, ConfigDef.Range.atLeast(1), Importance.LOW,
                    "Maximum time one poll() spends skipping empty pages before returning.")
            .define(WINDOW_START_INITIAL, Type.STRING, "", Importance.MEDIUM,
                    "Value of " + TimeWindow.START + " for the first fetch: an ISO-8601 time such as "
                            + "2026-01-01T00:00:00Z, or a duration before the first fetch such as P7D or PT6H.")
            .define(WINDOW_FORMAT, Type.STRING, "iso", Importance.MEDIUM,
                    "How the time window placeholders are written: iso (2026-01-01T00:00:00Z), "
                            + "epoch_seconds, epoch_millis, or a pattern such as yyyy-MM-dd (UTC).")
            .define(TOPIC, Type.STRING, "rest-api", new ConfigDef.NonEmptyString(), Importance.LOW,
                    "Topic name set on every record. SingleStore only uses it as a label.");

    // Request
    private final String urlTemplate;
    private final Method method;
    private final String bodyTemplate;
    private final Map<String, String> headers;
    private final Duration connectTimeout;
    private final Duration requestTimeout;

    // Authentication
    private final AuthType authType;
    private final String authToken;
    private final String authUsername;
    private final String authPassword;
    private final String authHeaderName;
    private final String authQueryParam;

    // Response
    private final ResponseFormat responseFormat;
    private final JsonPath recordsPath;
    private final char csvDelimiter;
    private final char csvQuote;
    private final boolean csvFilterPrintable;

    // Pagination
    private final PaginationType paginationType;
    private final JsonPath paginationNextUrlPath;
    private final JsonPath paginationCursorPath;
    private final String paginationParam;
    private final PaginationTarget paginationTarget;
    private final Integer paginationPageSize;
    private final JsonPath paginationHasMorePath;

    // Schedule
    private final FetchMode fetchMode;
    private final long repeatIntervalMs;
    private final long pollTimeoutMs;
    private final TimeWindow timeWindow;
    private final boolean usesTimeWindow;
    private final String topic;

    public RestSourceConnectorConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);

        // Request
        this.urlTemplate = getString(URL);
        this.method = Method.valueOf(upper(METHOD));
        String body = getString(BODY);
        this.bodyTemplate = body.isEmpty() ? null : body;
        this.headers = parseHeaders();
        this.connectTimeout = Duration.ofMillis(getInt(CONNECT_TIMEOUT_MS));
        this.requestTimeout = Duration.ofMillis(getInt(REQUEST_TIMEOUT_MS));

        // Authentication
        this.authType = AuthType.valueOf(upper(AUTH_TYPE));
        this.authToken = secret(AUTH_TOKEN);
        this.authUsername = secret(AUTH_USERNAME);
        this.authPassword = secret(AUTH_PASSWORD);
        this.authHeaderName = getString(AUTH_HEADER_NAME);
        this.authQueryParam = getString(AUTH_QUERY_PARAM);

        // Response
        this.responseFormat = ResponseFormat.valueOf(upper(RESPONSE_FORMAT));
        this.recordsPath = new JsonPath(getString(RECORDS_PATH));
        this.csvDelimiter = parseCsvDelimiter(getString(CSV_DELIMITER), responseFormat);
        this.csvQuote = parseCsvQuote(getString(CSV_QUOTE), responseFormat);
        this.csvFilterPrintable = getBoolean(CSV_FILTER_PRINTABLE);

        // Pagination
        this.paginationType = PaginationType.valueOf(upper(PAGINATION_TYPE));
        this.paginationNextUrlPath = parseOptionalPath(getString(PAGINATION_NEXT_URL_PATH));
        this.paginationCursorPath = parseOptionalPath(getString(PAGINATION_CURSOR_PATH));
        this.paginationParam = parsePaginationParam(getString(PAGINATION_PARAM), paginationType);
        this.paginationTarget = PaginationTarget.valueOf(upper(PAGINATION_TARGET));
        this.paginationPageSize = getInt(PAGINATION_PAGE_SIZE);
        this.paginationHasMorePath = parseOptionalPath(getString(PAGINATION_HAS_MORE_PATH));

        // Schedule
        this.fetchMode = FetchMode.valueOf(upper(FETCH_MODE));
        this.repeatIntervalMs = getLong(REPEAT_INTERVAL_MS);
        this.pollTimeoutMs = getInt(POLL_TIMEOUT_MS);
        this.timeWindow = createTimeWindow();
        this.usesTimeWindow = TimeWindow.usesWindow(urlTemplate)
                || (bodyTemplate != null && TimeWindow.usesWindow(bodyTemplate));
        this.topic = getString(TOPIC);

        JsonNode sampleBody = validateRequest();
        validateAuth();
        validatePagination(sampleBody);
        validateCsv();
    }

    public static ConfigDef configDef() {
        return CONFIG_DEF;
    }

    // Request

    /** {@link #URL} as configured, possibly with placeholders. */
    public String urlTemplate() {
        return urlTemplate;
    }

    public Method method() {
        return method;
    }

    /** {@link #BODY} as configured, possibly with placeholders, or null when empty. */
    public String bodyTemplate() {
        return bodyTemplate;
    }

    /** Static request headers from the {@link #HEADER_PREFIX} settings. */
    public Map<String, String> headers() {
        return headers;
    }

    public Duration connectTimeout() {
        return connectTimeout;
    }

    public Duration requestTimeout() {
        return requestTimeout;
    }

    // Authentication

    public AuthType authType() {
        return authType;
    }

    public String authToken() {
        return authToken;
    }

    public String authUsername() {
        return authUsername;
    }

    public String authPassword() {
        return authPassword;
    }

    public String authHeaderName() {
        return authHeaderName;
    }

    public String authQueryParam() {
        return authQueryParam;
    }

    // Response

    public ResponseFormat responseFormat() {
        return responseFormat;
    }

    public JsonPath recordsPath() {
        return recordsPath;
    }

    public char csvDelimiter() {
        return csvDelimiter;
    }

    public char csvQuote() {
        return csvQuote;
    }

    public boolean csvFilterPrintable() {
        return csvFilterPrintable;
    }

    // Pagination

    public PaginationType paginationType() {
        return paginationType;
    }

    public JsonPath paginationNextUrlPath() {
        return paginationNextUrlPath;
    }

    public JsonPath paginationCursorPath() {
        return paginationCursorPath;
    }

    /** The pagination parameter, with the defaults 'page' and 'offset' filled in. */
    public String paginationParam() {
        return paginationParam;
    }

    public PaginationTarget paginationTarget() {
        return paginationTarget;
    }

    /** Records per page, or null when not set. */
    public Integer paginationPageSize() {
        return paginationPageSize;
    }

    public JsonPath paginationHasMorePath() {
        return paginationHasMorePath;
    }

    // Schedule

    public FetchMode fetchMode() {
        return fetchMode;
    }

    public long repeatIntervalMs() {
        return repeatIntervalMs;
    }

    public long pollTimeoutMs() {
        return pollTimeoutMs;
    }

    public TimeWindow timeWindow() {
        return timeWindow;
    }

    /** True when {@link #URL} or {@link #BODY} uses a time window placeholder. */
    public boolean usesTimeWindow() {
        return usesTimeWindow;
    }

    public String topic() {
        return topic;
    }

    // Parsing helpers

    private Map<String, String> parseHeaders() {
        Map<String, String> parsed = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        originalsWithPrefix(HEADER_PREFIX).forEach((name, value) -> parsed.put(name, String.valueOf(value).trim()));
        return Collections.unmodifiableMap(new LinkedHashMap<>(parsed));
    }

    private static char parseCsvDelimiter(String raw, ResponseFormat format) {
        if (raw != null) {
            if (raw.equalsIgnoreCase("tab")) {
                return '\t';
            }
            if (raw.length() == 1) {
                return raw.charAt(0);
            }
        }
        if (format == ResponseFormat.CSV) {
            throw new ConfigException(CSV_DELIMITER, raw, "Must be one character or 'tab'");
        }
        return ',';
    }

    private static char parseCsvQuote(String raw, ResponseFormat format) {
        if (raw != null && raw.length() == 1) {
            return raw.charAt(0);
        }
        if (format == ResponseFormat.CSV) {
            throw new ConfigException(CSV_QUOTE, raw, "Must be one character");
        }
        return '"';
    }

    private static JsonPath parseOptionalPath(String path) {
        return path.isEmpty() ? null : new JsonPath(path);
    }

    private static String parsePaginationParam(String param, PaginationType type) {
        if (!param.isEmpty()) {
            return param;
        }
        return switch (type) {
            case PAGE -> "page";
            case OFFSET -> "offset";
            default -> "";
        };
    }

    // Validation of settings that depend on each other

    private TimeWindow createTimeWindow() {
        String format = getString(WINDOW_FORMAT);
        String initialStart = getString(WINDOW_START_INITIAL);
        try {
            new TimeWindow(format, "");
        } catch (IllegalArgumentException e) {
            throw new ConfigException(WINDOW_FORMAT, format, e.getMessage());
        }
        try {
            TimeWindow window = new TimeWindow(format, initialStart);
            boolean usesStart = urlTemplate.contains(TimeWindow.START)
                    || (bodyTemplate != null && bodyTemplate.contains(TimeWindow.START));
            if (usesStart && initialStart.isEmpty()) {
                throw new IllegalArgumentException(
                        "Required because " + URL + " or " + BODY + " uses " + TimeWindow.START);
            }
            return window;
        } catch (IllegalArgumentException e) {
            throw new ConfigException(WINDOW_START_INITIAL, initialStart, e.getMessage());
        }
    }

    private JsonNode validateRequest() {
        JsonNode sampleBody = null;
        if (bodyTemplate != null) {
            if (method != Method.POST) {
                throw new ConfigException(BODY, bodyTemplate, "A request body needs " + METHOD + "=POST");
            }
            String sample = timeWindow.fillBody(bodyTemplate, SAMPLE_TIME, SAMPLE_TIME);
            try {
                sampleBody = MAPPER.readTree(sample);
            } catch (JsonProcessingException e) {
                throw new ConfigException(BODY, bodyTemplate, "Not valid JSON (placeholders filled in: " + sample + "): "
                        + e.getOriginalMessage());
            }
        }
        headers.forEach((name, value) -> validateHeader(HEADER_PREFIX + name, name, value));
        return sampleBody;
    }

    private void validateAuth() {
        if (authType == AuthType.NONE) {
            return;
        }
        if (authType == AuthType.BASIC) {
            if (authUsername.isEmpty()) {
                throw new ConfigException(AUTH_USERNAME, "[hidden]", "Required for " + AUTH_TYPE + "=basic");
            }
        } else if (authToken.isEmpty()) {
            throw new ConfigException(AUTH_TOKEN, "[hidden]",
                    "Required for " + AUTH_TYPE + "=" + authType.name().toLowerCase(Locale.ROOT));
        }

        String authHeader = null;
        if (authType == AuthType.RAW_HEADER) {
            authHeader = authHeaderName;
            validateHeaderName(AUTH_HEADER_NAME, authHeader);
        } else if (authType != AuthType.QUERY_PARAM) {
            authHeader = "Authorization";
        }
        RequestAuth.from(this).headers().forEach((name, value) ->
                validateHeader(authType == AuthType.BASIC ? AUTH_USERNAME : AUTH_TOKEN, name, value));
        if (authHeader != null) {
            for (String name : headers.keySet()) {
                if (name.equalsIgnoreCase(authHeader)) {
                    throw new ConfigException(HEADER_PREFIX + name, "[hidden]",
                            "Conflicts with the " + authHeader + " header set by " + AUTH_TYPE);
                }
            }
        }

        if (authType == AuthType.QUERY_PARAM) {
            if (authQueryParam.isEmpty()) {
                throw new ConfigException(AUTH_QUERY_PARAM, authQueryParam, "Required for " + AUTH_TYPE + "=query_param");
            }
            if (Urls.getQueryParam(sampleUrl(), authQueryParam) != null) {
                throw new ConfigException(URL, urlTemplate, "Remove '" + authQueryParam
                        + "' from " + URL + "; " + AUTH_TYPE + "=query_param adds it from " + AUTH_TOKEN);
            }
        }
    }

    private void validatePagination(JsonNode sampleBody) {
        boolean hasMore = paginationHasMorePath != null;
        if (hasMore && (paginationType == PaginationType.NONE || paginationType == PaginationType.LINK_HEADER)) {
            throw new ConfigException(PAGINATION_HAS_MORE_PATH, paginationHasMorePath,
                    "Only used with next_url, cursor, page and offset pagination");
        }

        switch (paginationType) {
            case NEXT_URL:
                require(PAGINATION_NEXT_URL_PATH, paginationNextUrlPath, "next_url");
                break;
            case CURSOR:
                require(PAGINATION_CURSOR_PATH, paginationCursorPath, "cursor");
                require(PAGINATION_PARAM, paginationParam, "cursor");
                validateTarget(sampleBody);
                break;
            case PAGE:
                if (paginationPageSize == null && !hasMore) {
                    throw new ConfigException(PAGINATION_PAGE_SIZE, null,
                            "page pagination needs " + PAGINATION_PAGE_SIZE + " or " + PAGINATION_HAS_MORE_PATH);
                }
                validateTarget(sampleBody);
                requireStartValue(sampleBody);
                break;
            case OFFSET:
                if (paginationPageSize == null) {
                    throw new ConfigException(PAGINATION_PAGE_SIZE, null, "Required for offset pagination");
                }
                validateTarget(sampleBody);
                requireStartValue(sampleBody);
                break;
            default:
                break;
        }
    }

    /** Body targets need a POST with a JSON object body. */
    private void validateTarget(JsonNode sampleBody) {
        if (paginationTarget != PaginationTarget.BODY) {
            return;
        }
        if (method != Method.POST) {
            throw new ConfigException(PAGINATION_TARGET, "body", "Needs " + METHOD + "=POST");
        }
        if (sampleBody != null && !sampleBody.isObject()) {
            throw new ConfigException(BODY, bodyTemplate, "Must be a JSON object when " + PAGINATION_TARGET + "=body");
        }
    }

    /** Page and offset pagination count up from the value in the first request, so it must be there. */
    private void requireStartValue(JsonNode sampleBody) {
        if (paginationTarget == PaginationTarget.PARAMS) {
            String value = Urls.getQueryParam(sampleUrl(), paginationParam);
            if (value == null || !value.matches("-?\\d+")) {
                throw new ConfigException(URL, urlTemplate, "Add the first "
                        + paginationType.name().toLowerCase(Locale.ROOT)
                        + " to the query string, for example " + paginationParam + "="
                        + (paginationType == PaginationType.PAGE ? 1 : 0));
            }
        } else {
            if (sampleBody == null || !sampleBody.path(paginationParam).canConvertToLong()) {
                throw new ConfigException(BODY, bodyTemplate == null ? "" : bodyTemplate, "Add the first "
                        + paginationType.name().toLowerCase(Locale.ROOT)
                        + " as the number field '" + paginationParam + "'");
            }
        }
    }

    private void validateCsv() {
        if (responseFormat != ResponseFormat.CSV) {
            return;
        }
        if (csvQuote == csvDelimiter) {
            throw new ConfigException(CSV_QUOTE, String.valueOf(csvQuote), "Must differ from " + CSV_DELIMITER);
        }
        if (!recordsPath.isRoot()) {
            throw new ConfigException(RECORDS_PATH, recordsPath, "Not used with " + RESPONSE_FORMAT + "=csv");
        }
        if (paginationType == PaginationType.NEXT_URL || paginationType == PaginationType.CURSOR
                || paginationHasMorePath != null) {
            throw new ConfigException(RESPONSE_FORMAT, "csv",
                    "CSV responses work with none, link_header, page or offset pagination, without "
                            + PAGINATION_HAS_MORE_PATH);
        }
    }

    private static void require(String key, Object value, String paginationType) {
        if (value == null || (value instanceof String s && s.isEmpty())) {
            throw new ConfigException(key, "", "Required for " + paginationType + " pagination");
        }
    }

    private URI sampleUrl() {
        return URI.create(timeWindow.fillUrl(urlTemplate, SAMPLE_TIME, SAMPLE_TIME));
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

    private static ConfigDef.Validator enumValues(Class<? extends Enum<?>> type) {
        String[] names = Arrays.stream(type.getEnumConstants()).map(Enum::name).toArray(String[]::new);
        return ConfigDef.CaseInsensitiveValidString.in(names);
    }
}
