package com.singlestore.kafka.connect.rest;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads and changes query parameters without touching the rest of the URL. Other parameters
 * keep their exact original encoding and order.
 */
final class Urls {

    /** Characters left as they are when a value is put into a URL. Everything else is percent-encoded. */
    private static final String SAFE_CHARACTERS = "-._~:@!$'()*,;/";

    private Urls() {
    }

    /** Returns the first value of the query parameter, decoded, or null when it is absent. */
    static String getQueryParam(URI url, String name) {
        for (String pair : queryPairs(url)) {
            if (name.equals(decode(nameOf(pair)))) {
                int eq = pair.indexOf('=');
                return eq < 0 ? "" : decode(pair.substring(eq + 1));
            }
        }
        return null;
    }

    /** Sets the query parameter, replacing the first occurrence or adding it at the end. */
    static URI setQueryParam(URI url, String name, String value) {
        String encoded = encode(name) + "=" + encode(value);
        List<String> pairs = new ArrayList<>();
        boolean replaced = false;
        for (String pair : queryPairs(url)) {
            if (name.equals(decode(nameOf(pair)))) {
                if (!replaced) {
                    pairs.add(encoded);
                    replaced = true;
                }
            } else {
                pairs.add(pair);
            }
        }
        if (!replaced) {
            pairs.add(encoded);
        }
        return withQuery(url, String.join("&", pairs));
    }

    /** Removes every occurrence of the query parameter. */
    static URI removeQueryParam(URI url, String name) {
        List<String> pairs = new ArrayList<>();
        for (String pair : queryPairs(url)) {
            if (!name.equals(decode(nameOf(pair)))) {
                pairs.add(pair);
            }
        }
        return withQuery(url, String.join("&", pairs));
    }

    /**
     * Resolves a link from the API against the current URL, following RFC 3986.
     *
     * <p>{@link URI#resolve} follows the older RFC 2396: it drops the last path segment for a
     * query-only link such as {@code ?page=2}, and joins a relative path to a URL with no path
     * without a slash. Both cases are handled here.
     *
     * @throws IllegalArgumentException if the link is not a valid URI
     */
    static URI resolve(URI base, String link) {
        URI reference = URI.create(link.trim());
        if (reference.isAbsolute()) {
            return reference;
        }
        if (reference.getRawAuthority() == null && reference.getRawPath().isEmpty()) {
            // "?query" (with or without "#fragment"): same path, new query.
            String query = reference.getRawQuery() != null ? reference.getRawQuery() : base.getRawQuery();
            StringBuilder text = new StringBuilder(base.getScheme()).append("://").append(base.getRawAuthority());
            text.append(base.getRawPath() == null ? "" : base.getRawPath());
            if (query != null) {
                text.append('?').append(query);
            }
            if (reference.getRawFragment() != null) {
                text.append('#').append(reference.getRawFragment());
            }
            return URI.create(text.toString());
        }
        if (base.getRawPath() == null || base.getRawPath().isEmpty()) {
            base = URI.create(base.getScheme() + "://" + base.getRawAuthority() + "/");
        }
        return base.resolve(reference);
    }

    /** Percent-encodes a value (UTF-8) so it can go anywhere in a URL query or path. */
    static String encode(String value) {
        StringBuilder out = new StringBuilder();
        for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
            char c = (char) (b & 0xFF);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
                    || SAFE_CHARACTERS.indexOf(c) >= 0) {
                out.append(c);
            } else {
                out.append('%').append(String.format("%02X", b & 0xFF));
            }
        }
        return out.toString();
    }

    private static List<String> queryPairs(URI url) {
        String query = url.getRawQuery();
        List<String> pairs = new ArrayList<>();
        if (query != null) {
            for (String pair : query.split("&")) {
                if (!pair.isEmpty()) {
                    pairs.add(pair);
                }
            }
        }
        return pairs;
    }

    private static String nameOf(String pair) {
        int eq = pair.indexOf('=');
        return eq < 0 ? pair : pair.substring(0, eq);
    }

    private static String decode(String raw) {
        return URLDecoder.decode(raw, StandardCharsets.UTF_8);
    }

    private static URI withQuery(URI url, String rawQuery) {
        StringBuilder text = new StringBuilder();
        text.append(url.getScheme()).append("://").append(url.getRawAuthority());
        if (url.getRawPath() != null) {
            text.append(url.getRawPath());
        }
        if (!rawQuery.isEmpty()) {
            text.append('?').append(rawQuery);
        }
        if (url.getRawFragment() != null) {
            text.append('#').append(url.getRawFragment());
        }
        return URI.create(text.toString());
    }
}
