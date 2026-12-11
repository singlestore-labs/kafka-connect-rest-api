package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpHeaders;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class PaginatorTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void noPagination() throws Exception {
        assertNull(next(paginator("rest.url", "https://api.example.com/x"), get("https://api.example.com/x"), "[]", 5));
    }

    @Test
    void linkHeaderFollowsRelNext() {
        Paginator paginator = paginator("rest.url", "https://api.example.com/users?limit=2", "rest.pagination.type", "link_header");
        RestRequest request = get("https://api.example.com/users?limit=2");

        assertEquals(get("https://api.example.com/users?after=abc&limit=2"), paginator.next(request,
                response(Map.of("Link", List.of("<https://api.example.com/users?limit=2>; rel=\"self\", "
                        + "<https://api.example.com/users?after=abc&limit=2>; rel=\"next\""))), null, 2));
        assertEquals(get("https://api.example.com/users?page=3"), paginator.next(request,
                response(Map.of("Link", List.of("</users?page=3>; rel=next"))), null, 2));
        assertNull(paginator.next(request, response(Map.of("Link", List.of("<https://x/1>; rel=\"prev\""))), null, 2));
        assertNull(paginator.next(request, response(Map.of()), null, 2));
    }

    @Test
    void nextUrlReadsTheUrlFromTheBody() throws Exception {
        Paginator paginator = paginator("rest.url", "https://api.example.com/ciq/v1/plans",
                "rest.pagination.type", "next_url", "rest.pagination.next.url.path", "next");
        RestRequest request = get("https://api.example.com/ciq/v1/plans");

        assertEquals(get("https://api.example.com/ciq/v1/plans?page=2"),
                next(paginator, request, "{\"next\": \"https://api.example.com/ciq/v1/plans?page=2\"}", 1));
        assertEquals(get("https://api.example.com/ciq/v1/plans?page=3"),
                next(paginator, request, "{\"next\": \"/ciq/v1/plans?page=3\"}", 1));
        assertNull(next(paginator, request, "{\"next\": null}", 1));
        assertNull(next(paginator, request, "{}", 1));
    }

    @Test
    void hasMoreFlagStopsPaginationWhenFalse() throws Exception {
        Paginator paginator = paginator("rest.url", "https://api.example.com/x",
                "rest.pagination.type", "next_url", "rest.pagination.next.url.path", "links.next",
                "rest.pagination.has.more.path", "meta.has_more");
        RestRequest request = get("https://api.example.com/x");

        assertNull(next(paginator, request, "{\"links\": {\"next\": \"/x?p=2\"}, \"meta\": {\"has_more\": false}}", 1));
        assertEquals(get("https://api.example.com/x?p=2"),
                next(paginator, request, "{\"links\": {\"next\": \"/x?p=2\"}, \"meta\": {\"has_more\": true}}", 1));
    }

    @Test
    void cursorInTheQueryString() throws Exception {
        Paginator paginator = paginator("rest.url", "https://api.example.com/incidents?page_size=25",
                "rest.pagination.type", "cursor", "rest.pagination.cursor.path", "pagination_meta.after",
                "rest.pagination.param", "after");

        RestRequest second = next(paginator, get("https://api.example.com/incidents?page_size=25"),
                "{\"pagination_meta\": {\"after\": \"01H\"}}", 25);
        assertEquals(get("https://api.example.com/incidents?page_size=25&after=01H"), second);
        assertEquals(get("https://api.example.com/incidents?page_size=25&after=02J"),
                next(paginator, second, "{\"pagination_meta\": {\"after\": \"02J\"}}", 25));
        assertNull(next(paginator, second, "{\"pagination_meta\": {\"after\": \"\"}}", 25));
        assertNull(next(paginator, second, "{\"pagination_meta\": {}}", 25));
    }

    @Test
    void cursorInTheBodyKeepsItsJsonType() throws Exception {
        Paginator paginator = paginator("rest.url", "https://api.example.com/search", "rest.method", "POST",
                "rest.body", "{\"query\": \"x\"}", "rest.pagination.type", "cursor",
                "rest.pagination.cursor.path", "next_token", "rest.pagination.param", "token",
                "rest.pagination.target", "body");
        RestRequest request = new RestRequest(URI.create("https://api.example.com/search"), "{\"query\": \"x\"}");

        assertEquals("{\"query\":\"x\",\"token\":42}", next(paginator, request, "{\"next_token\": 42}", 1).body());
        assertEquals("{\"query\":\"x\",\"token\":\"t\"}", next(paginator, request, "{\"next_token\": \"t\"}", 1).body());
    }

    @Test
    void pageNumberStopsOnAShortPage() throws Exception {
        Paginator paginator = paginator("rest.url", "https://gitlab.example.com/api/v4/projects?per_page=2&page=1",
                "rest.pagination.type", "page", "rest.pagination.page.size", "2");
        RestRequest request = get("https://gitlab.example.com/api/v4/projects?per_page=2&page=1");

        assertEquals(get("https://gitlab.example.com/api/v4/projects?per_page=2&page=2"), next(paginator, request, "[1,2]", 2));
        assertNull(next(paginator, request, "[1]", 1));
    }

    @Test
    void pageNumberWithAHasMoreFlagIgnoresThePageSize() throws Exception {
        Paginator paginator = paginator("rest.url", "https://api.example.com/x?page=0",
                "rest.pagination.type", "page", "rest.pagination.has.more.path", "pagination.hasNextPage");
        RestRequest request = get("https://api.example.com/x?page=0");

        assertEquals(get("https://api.example.com/x?page=1"),
                next(paginator, request, "{\"pagination\": {\"hasNextPage\": true}}", 0));
        assertNull(next(paginator, request, "{\"pagination\": {\"hasNextPage\": false}}", 50));
    }

    @Test
    void pageNumberInTheBody() throws Exception {
        Paginator paginator = paginator("rest.url", "https://api.example.com/events", "rest.method", "POST",
                "rest.body", "{\"page\": 1, \"pageSize\": 2}", "rest.pagination.type", "page",
                "rest.pagination.target", "body", "rest.pagination.page.size", "2");
        RestRequest request = new RestRequest(URI.create("https://api.example.com/events"), "{\"page\": 1, \"pageSize\": 2}");

        assertEquals(new RestRequest(request.url(), "{\"page\":2,\"pageSize\":2}"), next(paginator, request, "[1,2]", 2));
    }

    @Test
    void offsetStepsByThePageSize() throws Exception {
        Paginator paginator = paginator("rest.url", "https://api.example.com/devices?limit=300&offset=0",
                "rest.pagination.type", "offset", "rest.pagination.page.size", "300");
        RestRequest request = get("https://api.example.com/devices?limit=300&offset=0");

        RestRequest second = next(paginator, request, "[]", 300);
        assertEquals(get("https://api.example.com/devices?limit=300&offset=300"), second);
        assertEquals(get("https://api.example.com/devices?limit=300&offset=600"), next(paginator, second, "[]", 300));
        assertNull(next(paginator, second, "[]", 299));
    }

    private static Paginator paginator(String... settings) {
        Map<String, String> props = new HashMap<>();
        for (int i = 0; i < settings.length; i += 2) {
            props.put(settings[i], settings[i + 1]);
        }
        return Paginator.create(new RestSourceConnectorConfig(props));
    }

    private static RestRequest next(Paginator paginator, RestRequest request, String json, int recordCount)
            throws Exception {
        JsonNode body = MAPPER.readTree(json);
        return paginator.next(request, response(Map.of()), body, recordCount);
    }

    private static RestRequest get(String url) {
        return new RestRequest(URI.create(url), null);
    }

    private static RestResponse response(Map<String, List<String>> headers) {
        return new RestResponse(200, HttpHeaders.of(headers, (name, value) -> true), new byte[0]);
    }
}
