package com.singlestore.kafka.connect.rest;

import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class UrlsTest {

    @Test
    void getsADecodedQueryParam() {
        URI url = URI.create("https://api.example.com/x?q=a%20b&flag&page=2");

        assertEquals("a b", Urls.getQueryParam(url, "q"));
        assertEquals("", Urls.getQueryParam(url, "flag"));
        assertEquals("2", Urls.getQueryParam(url, "page"));
        assertNull(Urls.getQueryParam(url, "missing"));
    }

    @Test
    void replacesAParamAndKeepsTheOthersExactly() {
        URI url = URI.create("https://api.example.com/v1/x?q=x%2By&page=1&b=2#top");

        assertEquals("https://api.example.com/v1/x?q=x%2By&page=2&b=2#top",
                Urls.setQueryParam(url, "page", "2").toString());
    }

    @Test
    void addsAMissingParamAndEncodesIt() {
        URI url = URI.create("https://api.example.com/x");

        assertEquals("https://api.example.com/x?cursor=a%20b%26c%2B%3D",
                Urls.setQueryParam(url, "cursor", "a b&c+=").toString());
    }

    @Test
    void removesEveryOccurrence() {
        assertEquals("https://api.example.com/x?a=1",
                Urls.removeQueryParam(URI.create("https://api.example.com/x?key=1&a=1&key=2"), "key").toString());
        assertEquals("https://api.example.com/x",
                Urls.removeQueryParam(URI.create("https://api.example.com/x?key=1"), "key").toString());
    }

    @Test
    void resolvesLinksLikeABrowser() {
        URI base = URI.create("https://api.example.com/v1/items?limit=100");

        assertEquals("https://api.example.com/v1/items?limit=100&cursor=abc", Urls.resolve(base, "?limit=100&cursor=abc").toString());
        assertEquals("https://api.example.com/v1/other?page=2", Urls.resolve(base, "other?page=2").toString());
        assertEquals("https://api.example.com/v2/items?page=2", Urls.resolve(base, "/v2/items?page=2").toString());
        assertEquals("https://other.example.com/x", Urls.resolve(base, "https://other.example.com/x").toString());
        assertEquals("https://api.example.com/items?page=2",
                Urls.resolve(URI.create("https://api.example.com?x=1"), "items?page=2").toString());
    }

    @Test
    void encodesForUseInAUrl() {
        assertEquals("2026-01-01T00:00:00Z", Urls.encode("2026-01-01T00:00:00Z"));
        assertEquals("2026-01-01%2000:00", Urls.encode("2026-01-01 00:00"));
        assertEquals("caf%C3%A9%2B", Urls.encode("café+"));
    }
}
