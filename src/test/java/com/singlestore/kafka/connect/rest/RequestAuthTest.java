package com.singlestore.kafka.connect.rest;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RequestAuthTest {

    private static final URI URL = URI.create("https://api.example.com/x?a=1");

    @Test
    void none() {
        RequestAuth auth = auth("rest.auth.type", "none");

        assertEquals(Map.of(), auth.headers());
        assertEquals(URL, auth.addTo(URL));
    }

    @Test
    void bearerAndSsws() {
        assertEquals(Map.of("Authorization", "Bearer t"), auth("rest.auth.type", "bearer", "rest.auth.token", "t").headers());
        assertEquals(Map.of("Authorization", "SSWS t"), auth("rest.auth.type", "SSWS", "rest.auth.token", "t").headers());
    }

    @Test
    void rawHeaderSendsTheTokenAsIs() {
        assertEquals(Map.of("Authorization", "t"), auth("rest.auth.type", "raw_header", "rest.auth.token", "t").headers());
        assertEquals(Map.of("X-Api-Key", "t"), auth("rest.auth.type", "raw_header", "rest.auth.token", "t",
                "rest.auth.header.name", "X-Api-Key").headers());
    }

    @Test
    void basic() {
        assertEquals(Map.of("Authorization", "Basic dXNlcjpwYXNz"),
                auth("rest.auth.type", "basic", "rest.auth.username", "user", "rest.auth.password", "pass").headers());
        // API key as the user name with an empty password, as Cursor expects.
        assertEquals(Map.of("Authorization", "Basic a2V5Og=="),
                auth("rest.auth.type", "basic", "rest.auth.username", "key").headers());
    }

    @Test
    void queryParamIsAddedOnlyWhenSending() {
        RequestAuth auth = auth("rest.auth.type", "query_param", "rest.auth.query.param", "api_key",
                "rest.auth.token", "k");

        assertEquals(Map.of(), auth.headers());
        assertEquals(URI.create("https://api.example.com/x?a=1&api_key=k"), auth.addTo(URL));
        assertEquals(URL, auth.strip(URI.create("https://api.example.com/x?api_key=k&a=1")));
    }

    @Test
    void redactsEverySecret() {
        RequestAuth auth = auth("rest.auth.type", "basic", "rest.auth.username", "u5er", "rest.auth.password", "pa55");

        assertEquals("login [hidden]/[hidden] failed", auth.redact("login u5er/pa55 failed"));
    }

    private static RequestAuth auth(String... settings) {
        Map<String, String> props = new HashMap<>();
        props.put("rest.url", "https://api.example.com/x");
        for (int i = 0; i < settings.length; i += 2) {
            props.put(settings[i], settings[i + 1]);
        }
        return RequestAuth.from(new RestSourceConnectorConfig(props));
    }
}
