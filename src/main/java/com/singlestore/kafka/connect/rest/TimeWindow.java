package com.singlestore.kafka.connect.rest;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Fills the {@code {window_start}} and {@code {window_end}} placeholders in
 * {@link RestSourceConnectorConfig#URL rest.url} and {@link RestSourceConnectorConfig#BODY rest.body}.
 *
 * <p>Each fetch reads a time window. Its end is the time the fetch started; its start is the end
 * of the previous finished fetch, or {@link RestSourceConnectorConfig#WINDOW_START_INITIAL
 * rest.window.start.initial} for the first fetch. In {@code repeat} mode each fetch therefore asks
 * only for what changed since the previous fetch started, without gaps. Window times are whole
 * seconds, in UTC.
 */
final class TimeWindow {

    static final String START = "{window_start}";
    static final String END = "{window_end}";

    /** Anything shaped like a placeholder, used to reject unknown names. */
    private static final Pattern PLACEHOLDER = Pattern.compile("\\{[A-Za-z_][A-Za-z0-9_]*}");

    private final String format;
    private final DateTimeFormatter pattern;
    private final String initialStart;

    /**
     * @param format       {@code iso}, {@code epoch_seconds}, {@code epoch_millis}, or a
     *                     {@link DateTimeFormatter} pattern such as {@code yyyy-MM-dd}
     * @param initialStart start of the first window: an ISO-8601 instant, an ISO-8601 duration
     *                     before the first window's end, or empty
     * @throws IllegalArgumentException if either value is invalid
     */
    TimeWindow(String format, String initialStart) {
        this.format = format;
        this.pattern = isKeyword(format) ? null : patternFormatter(format);
        this.initialStart = initialStart;
        if (!initialStart.isEmpty()) {
            initialStart(Instant.EPOCH);
        }
    }

    /** Throws if the text contains a {name} placeholder other than {window_start} and {window_end}. */
    static void checkPlaceholders(String text) {
        Matcher matcher = PLACEHOLDER.matcher(text);
        while (matcher.find()) {
            String found = matcher.group();
            if (!found.equals(START) && !found.equals(END)) {
                throw new IllegalArgumentException(
                        "Unknown placeholder " + found + "; the supported ones are " + START + " and " + END);
            }
        }
    }

    static boolean usesWindow(String text) {
        return text.contains(START) || text.contains(END);
    }

    /** Start of the first window, or null when {@code rest.window.start.initial} is not set. */
    Instant initialStart(Instant firstWindowEnd) {
        if (initialStart.isEmpty()) {
            return null;
        }
        try {
            Instant start = initialStart.startsWith("P") || initialStart.startsWith("p")
                    ? firstWindowEnd.minus(Duration.parse(initialStart))
                    : Instant.parse(initialStart);
            return start.truncatedTo(ChronoUnit.SECONDS);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Expected an ISO-8601 instant such as 2026-01-01T00:00:00Z "
                    + "or a duration such as P1D or PT6H, got '" + initialStart + "'");
        }
    }

    String format(Instant time) {
        if (format.equalsIgnoreCase("epoch_seconds")) {
            return Long.toString(time.getEpochSecond());
        }
        if (format.equalsIgnoreCase("epoch_millis")) {
            return Long.toString(time.toEpochMilli());
        }
        if (format.equalsIgnoreCase("iso")) {
            return DateTimeFormatter.ISO_INSTANT.format(time);
        }
        return pattern.format(time);
    }

    /** Fills the placeholders in a URL, percent-encoding the values. */
    String fillUrl(String template, Instant start, Instant end) {
        return fill(template, start, end, true);
    }

    /** Fills the placeholders in a request body as plain text. */
    String fillBody(String template, Instant start, Instant end) {
        return fill(template, start, end, false);
    }

    private String fill(String template, Instant start, Instant end, boolean encode) {
        if (template.contains(START)) {
            String value = format(start);
            template = template.replace(START, encode ? Urls.encode(value) : value);
        }
        if (template.contains(END)) {
            String value = format(end);
            template = template.replace(END, encode ? Urls.encode(value) : value);
        }
        return template;
    }

    private static boolean isKeyword(String format) {
        return format.equalsIgnoreCase("iso") || format.equalsIgnoreCase("epoch_seconds")
                || format.equalsIgnoreCase("epoch_millis");
    }

    private static DateTimeFormatter patternFormatter(String format) {
        try {
            DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format).withZone(ZoneOffset.UTC);
            formatter.format(Instant.EPOCH);
            return formatter;
        } catch (IllegalArgumentException | DateTimeException e) {
            throw new IllegalArgumentException("Expected iso, epoch_seconds, epoch_millis or a date-time "
                    + "pattern such as yyyy-MM-dd, got '" + format + "': " + e.getMessage());
        }
    }
}
