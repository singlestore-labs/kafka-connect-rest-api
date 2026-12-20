package com.singlestore.kafka.connect.rest;

import java.net.http.HttpHeaders;

/** A successful (2xx) HTTP response. */
public record RestResponse(int status, HttpHeaders headers, byte[] body) {
}
