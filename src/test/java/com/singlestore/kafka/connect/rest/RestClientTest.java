package com.singlestore.kafka.connect.rest;

import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.Method;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestClientTest {

    private MockApi api;
    private RestClient client;

    @BeforeEach
    void setUp() throws Exception {
        api = new MockApi();
        client = client(Method.GET, Map.of(), auth());
    }

    @AfterEach
    void tearDown() {
        api.close();
    }

    @Test
    void returnsTheBodyOfASuccessfulResponse() throws Exception {
        api.respond(200, "[1,2]");

        assertEquals("[1,2]", body(client.send(get("/x?a=1"))));
        assertEquals("/x?a=1", api.lastRequestPath());
        assertEquals("GET", api.requests().get(0).method());
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 500, 502, 503, 504})
    void serverErrorsAndRateLimitsAreRetriable(int status) {
        api.respond(status, "try later");

        RetriableException e = assertThrows(RetriableException.class, () -> client.send(get("/x")));

        assertTrue(e.getMessage().contains("HTTP " + status), e.getMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 401, 403, 404, 501})
    void otherErrorsAreNotRetriable(int status) {
        api.respond(status, "no");

        ConnectException e = assertThrows(ConnectException.class, () -> client.send(get("/x")));

        assertFalse(e instanceof RetriableException);
    }

    @Test
    void errorMessageShowsTheStartOfALongBody() {
        api.respond(400, "x".repeat(2_000));

        ConnectException e = assertThrows(ConnectException.class, () -> client.send(get("/x")));

        assertTrue(e.getMessage().endsWith("x".repeat(500) + "..."), e.getMessage());
    }

    @Test
    void followsRedirects() throws Exception {
        api.respondWithHeaders(302, "", Map.of("Location", api.url("/moved").toString()))
                .respond(200, "[]");

        assertEquals("[]", body(client.send(get("/x"))));
        assertEquals("/moved", api.lastRequestPath());
    }

    @Test
    void timesOutWhenTheBodyStalls() {
        api.respondWithStalledBody(10_000);
        RestClient fastTimeout = new RestClient(Duration.ofSeconds(2), Duration.ofMillis(500), Method.GET,
                Map.of(), "application/json", auth());

        assertTimeout(Duration.ofSeconds(3), () -> {
            RetriableException e = assertThrows(RetriableException.class, () -> fastTimeout.send(get("/x")));
            assertTrue(e.getMessage().contains("timed out"), e.getMessage());
        });
    }

    @Test
    void connectionFailureIsRetriable() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }

        assertThrows(RetriableException.class,
                () -> client.send(new RestRequest(URI.create("http://127.0.0.1:" + closedPort + "/x"), null)));
    }

    @Test
    void postSendsTheJsonBody() throws Exception {
        api.respond(200, "[]");
        RestClient post = client(Method.POST, Map.of(), auth());

        post.send(new RestRequest(api.url("/search"), "{\"page\":1}"));

        MockApi.Request request = api.requests().get(0);
        assertEquals("POST", request.method());
        assertEquals("{\"page\":1}", request.body());
        assertEquals("application/json", request.headers().getFirst("Content-Type"));
    }

    @Test
    void postWithoutABodySendsAnEmptyOne() throws Exception {
        api.respond(200, "[]");

        client(Method.POST, Map.of(), auth()).send(get("/run"));

        assertEquals("POST", api.requests().get(0).method());
        assertEquals("", api.requests().get(0).body());
        assertNull(api.requests().get(0).headers().getFirst("Content-Type"));
    }

    @Test
    void sendsConfiguredHeadersOverTheDefaults() throws Exception {
        api.respond(200, "[]");
        RestClient withHeaders = client(Method.GET,
                Map.of("Accept", "application/vnd.github+json", "X-Api-Version", "2"), auth());

        withHeaders.send(get("/x"));

        assertEquals("application/vnd.github+json", api.lastRequestHeaders().getFirst("Accept"));
        assertEquals("2", api.lastRequestHeaders().getFirst("X-Api-Version"));
        assertTrue(api.lastRequestHeaders().getFirst("User-Agent").startsWith("singlestore-kafka-connect-rest/"));
    }

    @Test
    void sendsAuthHeaders() throws Exception {
        api.respond(200, "[]");

        client(Method.GET, Map.of(), auth("rest.auth.type", "bearer", "rest.auth.token", "t0ken")).send(get("/x"));

        assertEquals("Bearer t0ken", api.lastRequestHeaders().getFirst("Authorization"));
    }

    @Test
    void queryCredentialIsSentButNeverShownInErrors() {
        api.respond(401, "{\"error\": \"key s3cr3t-key is not valid\"}");
        RestClient withKey = client(Method.GET, Map.of(),
                auth("rest.auth.type", "query_param", "rest.auth.query.param", "api_key", "rest.auth.token", "s3cr3t-key"));

        ConnectException e = assertThrows(ConnectException.class, () -> withKey.send(get("/x?a=1")));

        assertEquals("/x?a=1&api_key=s3cr3t-key", api.lastRequestPath());
        assertFalse(e.getMessage().contains("s3cr3t-key"), e.getMessage());
        assertTrue(e.getMessage().contains("GET " + api.url("/x?a=1") + " returned HTTP 401"), e.getMessage());
        assertTrue(e.getMessage().contains("key [hidden] is not valid"), e.getMessage());
    }

    private RestClient client(Method method, Map<String, String> headers, RequestAuth auth) {
        return new RestClient(Duration.ofSeconds(2), Duration.ofSeconds(5), method, headers, "application/json", auth);
    }

    private static RequestAuth auth(String... settings) {
        Map<String, String> props = new HashMap<>();
        props.put("rest.url", "https://api.example.com/x");
        for (int i = 0; i < settings.length; i += 2) {
            props.put(settings[i], settings[i + 1]);
        }
        return RequestAuth.from(new RestSourceConnectorConfig(props));
    }

    private RestRequest get(String pathAndQuery) {
        return new RestRequest(api.url(pathAndQuery), null);
    }

    private static String body(RestResponse response) {
        return new String(response.body(), StandardCharsets.UTF_8);
    }
}
