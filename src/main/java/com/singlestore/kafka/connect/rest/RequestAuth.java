package com.singlestore.kafka.connect.rest;

import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.AuthType;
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
        RequestAuth auth = create(config);
        for (String secret : List.of(config.authToken(), config.authUsername(), config.authPassword())) {
            if (!secret.isEmpty()) {
                auth.secrets.add(secret);
                // The form a query_param token takes inside a URL.
                auth.secrets.add(Urls.encode(secret));
            }
        }
        return auth;
    }

    private static RequestAuth create(RestSourceConnectorConfig config) {
        AuthType type = config.authType();
        switch (type) {
            case BEARER:
                return header("Authorization", "Bearer " + config.authToken());
            case SSWS:
                return header("Authorization", "SSWS " + config.authToken());
            case RAW_HEADER:
                return header(config.authHeaderName(), config.authToken());
            case BASIC:
                String credentials = config.authUsername() + ":" + config.authPassword();
                return header("Authorization",
                        "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
            case QUERY_PARAM:
                return new RequestAuth(Map.of(), config.authQueryParam(), config.authToken());
            case NONE:
                return new RequestAuth(Map.of(), null, null);
            default:
                throw new IllegalArgumentException("Unsupported auth type " + type);
        }
    }

    private static RequestAuth header(String name, String value) {
        return new RequestAuth(Map.of(name, value), null, null);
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
     * a copy of the same kind with the secrets hidden and without the causes.
     */
    ConnectException redact(ConnectException e) {
        boolean mentionsSecret = false;
        for (Throwable t = e; t != null; t = t.getCause()) {
            String message = String.valueOf(t.getMessage());
            mentionsSecret |= !redact(message).equals(message);
        }
        if (!mentionsSecret) {
            return e;
        }
        String message = redact(String.valueOf(e.getMessage()));
        return e instanceof RetriableException ? new RetriableException(message) : new ConnectException(message);
    }
}
