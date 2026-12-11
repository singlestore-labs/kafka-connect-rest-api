package com.singlestore.kafka.connect.rest;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Local HTTP server for tests. Answers each request with the next queued response. */
final class MockApi implements AutoCloseable {

    /** A request the server received. {@code uri} is the path and query as sent. */
    record Request(String method, String uri, Headers headers, String body) {
    }

    private record Response(int status, String body, Map<String, String> headers, long stallMs) {
    }

    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final Queue<Response> responses = new ConcurrentLinkedQueue<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();

    MockApi() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.setExecutor(executor);
        server.start();
    }

    URI url(String pathAndQuery) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + pathAndQuery);
    }

    MockApi respond(int status, String body) {
        responses.add(new Response(status, body, Map.of(), 0));
        return this;
    }

    MockApi respondWithHeaders(int status, String body, Map<String, String> headers) {
        responses.add(new Response(status, body, headers, 0));
        return this;
    }

    /** Sends the headers and part of the body, then stalls for {@code stallMs}. */
    MockApi respondWithStalledBody(long stallMs) {
        responses.add(new Response(200, "[{\"id\":1}]", Map.of(), stallMs));
        return this;
    }

    List<Request> requests() {
        return requests;
    }

    int requestCount() {
        return requests.size();
    }

    Headers lastRequestHeaders() {
        return requests.get(requests.size() - 1).headers();
    }

    String lastRequestPath() {
        return requests.get(requests.size() - 1).uri();
    }

    private void handle(HttpExchange exchange) throws IOException {
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                exchange.getRequestHeaders(), body));

        Response response = responses.poll();
        if (response == null) {
            response = new Response(500, "MockApi: no response queued", Map.of(), 0);
        }
        byte[] bytes = response.body().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        response.headers().forEach((name, value) -> exchange.getResponseHeaders().set(name, value));

        try (OutputStream out = exchange.getResponseBody()) {
            if (response.stallMs() > 0) {
                exchange.sendResponseHeaders(response.status(), bytes.length);
                out.write(bytes, 0, 1);
                out.flush();
                sleep(response.stallMs());
                out.write(bytes, 1, bytes.length - 1);
            } else {
                exchange.sendResponseHeaders(response.status(), bytes.length == 0 ? -1 : bytes.length);
                out.write(bytes);
            }
        } catch (IOException e) {
            // The client gave up (for example after a timeout); nothing to do.
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
