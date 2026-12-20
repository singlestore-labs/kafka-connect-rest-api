package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Finds the records in a parsed JSON response, using the dotted
 * {@link RestSourceConnectorConfig#RECORDS_PATH rest.records.path}.
 *
 * <p>The value found at the path decides the records:
 * <ul>
 *   <li>array: one record per element</li>
 *   <li>object: one record</li>
 *   <li>missing or null: no records (logged as a warning when the path is missing)</li>
 *   <li>anything else: error</li>
 * </ul>
 */
class RecordExtractor {

    private static final Logger log = LoggerFactory.getLogger(RecordExtractor.class);

    private final JsonPath path;

    RecordExtractor(JsonPath path) {
        this.path = path;
    }

    List<JsonNode> extract(JsonNode response) {
        JsonNode node = path.find(response);

        if (node.isMissingNode()) {
            log.warn(path.isRoot()
                    ? "Response body is empty; no records"
                    : "Path '" + path + "' not found in the response; no records");
            return List.of();
        }
        if (node.isNull()) {
            return List.of();
        }
        if (node.isObject()) {
            return List.of(node);
        }
        if (node.isArray()) {
            List<JsonNode> records = new ArrayList<>(node.size());
            node.forEach(records::add);
            return records;
        }
        throw new ConnectException("Expected an array or object at "
                + (path.isRoot() ? "the response root" : "path '" + path + "'")
                + ", found " + node.getNodeType());
    }
}
