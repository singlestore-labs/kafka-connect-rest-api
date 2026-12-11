package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.singlestore.kafka.connect.rest.RestSourceConnectorConfig.PaginationTarget;
import org.apache.kafka.connect.errors.ConnectException;

import java.io.IOException;
import java.net.URI;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Works out the request for the next page from the current request and its response.
 *
 * <p>{@link #next} returns null when the current page was the last one.
 */
interface Paginator {

    /**
     * @param request     the request that produced this page
     * @param response    the page's response
     * @param json        the parsed response body, or null for CSV responses
     * @param recordCount number of records found on this page
     */
    RestRequest next(RestRequest request, RestResponse response, JsonNode json, int recordCount);

    static Paginator create(RestSourceConnectorConfig config) {
        JsonPath hasMore = config.paginationHasMorePath().isEmpty()
                ? null : new JsonPath(config.paginationHasMorePath());
        switch (config.paginationType()) {
            case NONE:
                return (request, response, json, recordCount) -> null;
            case LINK_HEADER:
                return new LinkHeader();
            case NEXT_URL:
                return new NextUrl(new JsonPath(config.paginationNextUrlPath()), hasMore);
            case CURSOR:
                return new Cursor(new JsonPath(config.paginationCursorPath()), config.paginationParam(),
                        config.paginationTarget(), hasMore);
            case PAGE:
                return new Counter(config.paginationParam(), config.paginationTarget(), 1,
                        config.paginationPageSize(), hasMore);
            case OFFSET:
                return new Counter(config.paginationParam(), config.paginationTarget(),
                        config.paginationPageSize(), config.paginationPageSize(), hasMore);
            default:
                throw new IllegalArgumentException("Unsupported pagination type " + config.paginationType());
        }
    }

    /** Resolves a next-page link from the API against the current URL. */
    private static URI resolve(URI current, String link) {
        try {
            return Urls.resolve(current, link);
        } catch (IllegalArgumentException e) {
            throw new ConnectException("The API returned an invalid next page URL: " + link, e);
        }
    }

    /** True when the response has no has-more flag configured, or the flag is true. */
    private static boolean hasMore(JsonPath hasMore, JsonNode json) {
        return hasMore == null || (json != null && hasMore.find(json).asBoolean(false));
    }

    /** The URL in the {@code Link: <url>; rel="next"} response header (RFC 8288), as GitHub and Okta send. */
    final class LinkHeader implements Paginator {

        private static final Pattern LINK = Pattern.compile("<([^>]*)>([^<]*)");
        private static final Pattern REL = Pattern.compile("rel\\s*=\\s*\"?([^\";]*)\"?");

        @Override
        public RestRequest next(RestRequest request, RestResponse response, JsonNode json, int recordCount) {
            for (String header : response.headers().allValues("Link")) {
                Matcher link = LINK.matcher(header);
                while (link.find()) {
                    Matcher rel = REL.matcher(link.group(2));
                    if (rel.find() && isNext(rel.group(1))) {
                        return new RestRequest(resolve(request.url(), link.group(1)), request.body());
                    }
                }
            }
            return null;
        }

        private static boolean isNext(String relations) {
            for (String relation : relations.trim().split("\\s+")) {
                if (relation.equalsIgnoreCase("next")) {
                    return true;
                }
            }
            return false;
        }
    }

    /** The next page's URL, absolute or relative, at a path in the response body. */
    final class NextUrl implements Paginator {

        private final JsonPath urlPath;
        private final JsonPath hasMore;

        NextUrl(JsonPath urlPath, JsonPath hasMore) {
            this.urlPath = urlPath;
            this.hasMore = hasMore;
        }

        @Override
        public RestRequest next(RestRequest request, RestResponse response, JsonNode json, int recordCount) {
            if (!hasMore(hasMore, json)) {
                return null;
            }
            JsonNode next = urlPath.find(json);
            if (!next.isTextual() || next.asText().isBlank()) {
                return null;
            }
            return new RestRequest(resolve(request.url(), next.asText()), request.body());
        }
    }

    /** A cursor token from the response body, sent back as a query parameter or body field. */
    final class Cursor implements Paginator {

        private final JsonPath cursorPath;
        private final String param;
        private final PaginationTarget target;
        private final JsonPath hasMore;

        Cursor(JsonPath cursorPath, String param, PaginationTarget target, JsonPath hasMore) {
            this.cursorPath = cursorPath;
            this.param = param;
            this.target = target;
            this.hasMore = hasMore;
        }

        @Override
        public RestRequest next(RestRequest request, RestResponse response, JsonNode json, int recordCount) {
            if (!hasMore(hasMore, json)) {
                return null;
            }
            JsonNode cursor = cursorPath.find(json);
            if (!cursor.isValueNode() || cursor.isNull() || cursor.asText().isEmpty()) {
                return null;
            }
            if (target == PaginationTarget.PARAMS) {
                return new RestRequest(Urls.setQueryParam(request.url(), param, cursor.asText()), request.body());
            }
            ObjectNode body = Bodies.parse(request.body());
            body.set(param, cursor);
            return new RestRequest(request.url(), body.toString());
        }
    }

    /**
     * A number in the request that goes up by a fixed step per page: a page number (step 1) or
     * a record offset (step = page size). The first request must already contain it.
     *
     * <p>Stops when the has-more flag is false. Without a flag, stops after a page with fewer
     * records than the page size.
     */
    final class Counter implements Paginator {

        private final String param;
        private final PaginationTarget target;
        private final long step;
        private final Integer pageSize;
        private final JsonPath hasMore;

        Counter(String param, PaginationTarget target, long step, Integer pageSize, JsonPath hasMore) {
            this.param = param;
            this.target = target;
            this.step = step;
            this.pageSize = pageSize;
            this.hasMore = hasMore;
        }

        @Override
        public RestRequest next(RestRequest request, RestResponse response, JsonNode json, int recordCount) {
            boolean more = hasMore != null ? hasMore(hasMore, json) : recordCount >= pageSize;
            if (!more) {
                return null;
            }
            if (target == PaginationTarget.PARAMS) {
                long next = parseNumber(Urls.getQueryParam(request.url(), param)) + step;
                return new RestRequest(Urls.setQueryParam(request.url(), param, Long.toString(next)), request.body());
            }
            ObjectNode body = Bodies.parse(request.body());
            JsonNode current = body.path(param);
            if (!current.canConvertToLong()) {
                throw new ConnectException("Request body field '" + param + "' must be a number, found " + current);
            }
            body.put(param, current.asLong() + step);
            return new RestRequest(request.url(), body.toString());
        }

        private long parseNumber(String value) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException e) {
                throw new ConnectException("Query parameter '" + param + "' must be a number, found '" + value + "'");
            }
        }
    }

    /** Reads request bodies for the paginators that change a body field. */
    final class Bodies {

        private static final ObjectMapper MAPPER = new ObjectMapper();

        private Bodies() {
        }

        static ObjectNode parse(String body) {
            try {
                JsonNode node = body == null ? MAPPER.createObjectNode() : MAPPER.readTree(body);
                if (!node.isObject()) {
                    throw new ConnectException("rest.body must be a JSON object when rest.pagination.target is body");
                }
                return (ObjectNode) node;
            } catch (IOException e) {
                throw new ConnectException("rest.body is not valid JSON", e);
            }
        }
    }
}
