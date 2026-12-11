package com.singlestore.kafka.connect.rest;

import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.Method;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Sends HTTP requests to the API and returns successful responses.
 *
 * <p>Failures that may succeed on a later attempt (network errors, timeouts, HTTP 429 and
 * 5xx gateway/server errors) throw {@link RetriableException}. Every other non-2xx response
 * throws {@link ConnectException}. Error messages never contain the configured secrets.
 *
 * <p>Redirects are followed, except from https to http. Like most HTTP clients, the JDK drops
 * the Authorization header when a redirect goes to another host; other headers are sent along.
 */
class RestClient {

    static final Set<Integer> RETRYABLE_STATUS_CODES = Set.of(429, 500, 502, 503, 504);

    private static final int ERROR_BODY_PREVIEW_CHARS = 500;

    private final HttpClient httpClient;
    private final Duration requestTimeout;
    private final Method method;
    private final Map<String, String> headers;
    private final RequestAuth auth;

    /**
     * @param headers request headers; Accept, Content-Type (for bodies) and User-Agent get
     *                defaults unless given here
     */
    RestClient(Duration connectTimeout, Duration requestTimeout, Method method, Map<String, String> headers,
               String defaultAccept, RequestAuth auth) {
        this.httpClient = HttpClient.newBuilder()
                // HTTP/1.1 avoids the h2c upgrade header on plain http, which some servers reject.
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        this.requestTimeout = requestTimeout;
        this.method = method;
        Map<String, String> all = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        all.put("Accept", defaultAccept);
        all.put("User-Agent", "singlestore-kafka-connect-rest/" + Version.get());
        all.putAll(headers);
        all.putAll(auth.headers());
        this.headers = all;
        this.auth = auth;
    }

    RestResponse send(RestRequest request) throws InterruptedException {
        String description = method + " " + request.url();
        HttpResponse<byte[]> response = send(build(request, description), description);
        int status = response.statusCode();
        if (status >= 200 && status < 300) {
            return new RestResponse(status, response.headers(), response.body());
        }

        String message = auth.redact(description + " returned HTTP " + status + ": " + preview(response.body()));
        if (RETRYABLE_STATUS_CODES.contains(status)) {
            throw new RetriableException(message);
        }
        throw new ConnectException(message);
    }

    private HttpRequest build(RestRequest request, String description) {
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(auth.addTo(request.url()))
                    .timeout(requestTimeout);
            headers.forEach(builder::header);
            if (method == Method.POST) {
                if (request.body() != null && !headers.containsKey("Content-Type")) {
                    builder.header("Content-Type", "application/json");
                }
                builder.POST(request.body() == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(request.body(), StandardCharsets.UTF_8));
            } else {
                builder.GET();
            }
            return builder.build();
        } catch (IllegalArgumentException e) {
            // The JDK message may quote the URL or a header value, so it is redacted and not kept as the cause.
            throw new ConnectException(auth.redact("Cannot send " + description + ": " + e.getMessage()));
        }
    }

    private HttpResponse<byte[]> send(HttpRequest request, String description) throws InterruptedException {
        CompletableFuture<HttpResponse<byte[]>> future =
                httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray());
        try {
            // HttpRequest.timeout() stops counting once the response headers arrive, so a server
            // that stalls while sending the body would hang forever. Bound the whole exchange here.
            return future.get(requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new RetriableException(
                    auth.redact(description + " timed out after " + requestTimeout.toMillis() + " ms"), e);
        } catch (InterruptedException e) {
            future.cancel(true);
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            String message = auth.redact(description + " failed: " + cause);
            if (cause instanceof IOException) {
                throw new RetriableException(message, cause);
            }
            throw new ConnectException(message, cause);
        }
    }

    private static String preview(byte[] body) {
        if (body == null || body.length == 0) {
            return "(empty body)";
        }
        String text = new String(body, StandardCharsets.UTF_8).strip();
        return text.length() <= ERROR_BODY_PREVIEW_CHARS
                ? text
                : text.substring(0, ERROR_BODY_PREVIEW_CHARS) + "...";
    }
}
