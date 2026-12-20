package com.singlestore.kafka.connect.rest;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * Adds the configured credentials to each request.
 *
 * <p>Header credentials go in {@link #headers()}. A {@code query_param} credential is added to
 * the URL only when the request is sent ({@link #addTo}); {@link #strip} removes it from URLs the
 * API returns, so the secret never ends up in stored offsets. {@link #redact} hides the
 * {@code rest.auth.*} secrets in error messages, in case the API echoes one back.
 */
final class RequestAuth {

    private final Map<String, String> headers;
    private final String queryParam;
    private final String queryValue;
    private final List<String> secrets = new ArrayList<>();

    private RequestAuth(Map<String, String> headers, String queryParam, String queryValue) {
        this.headers = headers;
        this.queryParam = queryParam;
        this.queryValue = queryValue;
    }

    static RequestAuth from(RestSourceConnectorConfig config) {
        String token = config.authToken();
        RequestAuth auth = switch (config.authType()) {
            case BEARER -> new RequestAuth(Map.of("Authorization", "Bearer " + token), null, null);
            case SSWS -> new RequestAuth(Map.of("Authorization", "SSWS " + token), null, null);
            case RAW_HEADER -> new RequestAuth(Map.of(config.authHeaderName(), token), null, null);
            case BASIC -> new RequestAuth(Map.of("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                    (config.authUsername() + ":" + config.authPassword()).getBytes(StandardCharsets.UTF_8))),
                    null, null);
            case QUERY_PARAM -> new RequestAuth(Map.of(), config.authQueryParam(), token);
            case NONE -> new RequestAuth(Map.of(), null, null);
            default -> throw new IllegalArgumentException("Unsupported auth type " + config.authType());
        };
        for (String secret : List.of(token, config.authUsername(), config.authPassword())) {
            if (!secret.isEmpty()) {
                auth.secrets.add(secret);
                // The form a query_param token takes inside a URL.
                auth.secrets.add(Urls.encode(secret));
            }
        }
        return auth;
    }

    Map<String, String> headers() {
        return headers;
    }

    /** Returns the URL to send, with the query credential added. */
    URI addTo(URI url) {
        return queryParam == null ? url : Urls.setQueryParam(url, queryParam, queryValue);
    }

    /** Returns the URL without the query credential, safe to store and log. */
    URI strip(URI url) {
        return queryParam == null ? url : Urls.removeQueryParam(url, queryParam);
    }

    /** Replaces every configured secret in the text with [hidden]. */
    String redact(String text) {
        String result = text;
        for (String secret : secrets) {
            result = result.replace(secret, "[hidden]");
        }
        return result;
    }

    /**
     * Returns the exception unchanged when neither it nor its causes mention a secret, or else
     * a copy of the same kind with secrets hidden while preserving stack traces and causes.
     */
    ConnectException redact(ConnectException e) {
        if (secrets.isEmpty()) {
            return e;
        }
        Throwable cause = redactCause(e.getCause());
        if (cause == e.getCause() && !containsSecret(e.getMessage())) {
            return e;
        }
        String message = e.getMessage() == null ? null : redact(e.getMessage());
        ConnectException copy = e instanceof RetriableException
                ? new RetriableException(message, cause)
                : new ConnectException(message, cause);
        copy.setStackTrace(e.getStackTrace());
        return copy;
    }

    private Throwable redactCause(Throwable t) {
        if (t == null) {
            return null;
        }
        Throwable cause = redactCause(t.getCause());
        if (cause == t.getCause() && !containsSecret(t.getMessage())) {
            return t;
        }
        String message = t.getClass().getName() + ": " + redact(String.valueOf(t.getMessage()));
        Throwable copy = new RuntimeException(message, cause);
        copy.setStackTrace(t.getStackTrace());
        return copy;
    }

    private boolean containsSecret(String text) {
        if (text == null) {
            return false;
        }
        for (String secret : secrets) {
            if (text.contains(secret)) {
                return true;
            }
        }
        return false;
    }
}
