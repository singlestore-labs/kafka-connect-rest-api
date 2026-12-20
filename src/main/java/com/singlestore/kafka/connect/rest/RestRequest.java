package com.singlestore.kafka.connect.rest;

import java.net.URI;

/**
 * One page request: the URL (never containing a {@code query_param} credential) and the JSON
 * body, which is null when there is none.
 */
public record RestRequest(URI url, String body) {
}
