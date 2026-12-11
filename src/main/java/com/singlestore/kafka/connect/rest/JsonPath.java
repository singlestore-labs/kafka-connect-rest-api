package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * A dotted path into a JSON document, such as {@code data.items}. An empty path is the root.
 */
final class JsonPath {

    private final String text;
    private final String[] keys;

    JsonPath(String text) {
        this.text = text;
        this.keys = text.isEmpty() ? new String[0] : text.split("\\.");
    }

    boolean isRoot() {
        return keys.length == 0;
    }

    /** Returns the node at this path, or a MissingNode when a key is absent or a parent is not an object. */
    JsonNode find(JsonNode root) {
        JsonNode node = root;
        for (String key : keys) {
            node = node.path(key);
        }
        return node;
    }

    @Override
    public String toString() {
        return text;
    }
}
