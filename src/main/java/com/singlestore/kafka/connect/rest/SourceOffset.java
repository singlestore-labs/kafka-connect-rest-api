package com.singlestore.kafka.connect.rest;

import java.net.URI;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Source offset stored by Kafka Connect for a single endpoint.
 *
 * <p>Either {@link #resume} is set (a fetch is in progress and should continue from that request)
 * or {@link #fetchCompletedAt} is set (the fetch finished at that time).
 */
record SourceOffset(
        Long fetchStartedAt,
        Long recordIndex,
        Instant windowStart,
        Instant windowEnd,
        RestRequest resume,
        Instant fetchCompletedAt) {

    static final String FETCH_STARTED_AT = "fetch_started_at";
    static final String RECORD_INDEX = "record_index";
    static final String WINDOW_START = "window_start";
    static final String WINDOW_END = "window_end";
    static final String RESUME_URL = "resume_url";
    static final String RESUME_BODY = "resume_body";
    static final String FETCH_COMPLETED_AT = "fetch_completed_at";

    static SourceOffset fromMap(Map<String, Object> map) {
        if (map == null) {
            return null;
        }
        Object resumeUrl = map.get(RESUME_URL);
        RestRequest resume = null;
        if (resumeUrl instanceof String) {
            Object resumeBody = map.get(RESUME_BODY);
            resume = new RestRequest(
                    URI.create((String) resumeUrl),
                    resumeBody instanceof String ? (String) resumeBody : null);
        }
        return new SourceOffset(
                toLong(map.get(FETCH_STARTED_AT)),
                toLong(map.get(RECORD_INDEX)),
                toInstant(map.get(WINDOW_START)),
                toInstant(map.get(WINDOW_END)),
                resume,
                toInstant(map.get(FETCH_COMPLETED_AT)));
    }

    Map<String, Object> toMap() {
        Map<String, Object> map = new HashMap<>();
        if (fetchStartedAt != null) {
            map.put(FETCH_STARTED_AT, fetchStartedAt);
        }
        if (recordIndex != null) {
            map.put(RECORD_INDEX, recordIndex);
        }
        if (windowStart != null) {
            map.put(WINDOW_START, windowStart.toEpochMilli());
        }
        if (windowEnd != null) {
            map.put(WINDOW_END, windowEnd.toEpochMilli());
        }
        if (resume != null) {
            map.put(RESUME_URL, resume.url().toString());
            if (resume.body() != null) {
                map.put(RESUME_BODY, resume.body());
            }
        }
        if (fetchCompletedAt != null) {
            map.put(FETCH_COMPLETED_AT, fetchCompletedAt.toEpochMilli());
        }
        return map;
    }

    private static Long toLong(Object value) {
        return value instanceof Number ? ((Number) value).longValue() : null;
    }

    private static Instant toInstant(Object epochMillis) {
        Long millis = toLong(epochMillis);
        return millis != null ? Instant.ofEpochMilli(millis) : null;
    }
}
