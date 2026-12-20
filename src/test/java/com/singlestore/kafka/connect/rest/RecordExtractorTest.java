package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecordExtractorTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void rootArrayGivesOneRecordPerElement() throws Exception {
        assertEquals(List.of("{\"id\":1}", "{\"id\":2}"), extract("", "[{\"id\":1},{\"id\":2}]"));
    }

    @Test
    void rootObjectIsOneRecord() throws Exception {
        assertEquals(List.of("{\"id\":1}"), extract("", "{\"id\":1}"));
    }

    @Test
    void pathSelectsANestedArray() throws Exception {
        assertEquals(List.of("{\"id\":1}"), extract("data.items", "{\"data\":{\"items\":[{\"id\":1}]}}"));
    }

    @Test
    void pathToAnObjectIsOneRecord() throws Exception {
        assertEquals(List.of("{\"id\":1}"), extract("data", "{\"data\":{\"id\":1}}"));
    }

    @Test
    void emptyArrayGivesNoRecords() throws Exception {
        assertTrue(extract("data", "{\"data\":[]}").isEmpty());
    }

    @Test
    void missingPathGivesNoRecords() throws Exception {
        assertTrue(extract("data.items", "{\"data\":{}}").isEmpty());
        assertTrue(extract("data.items", "{\"data\":[{\"items\":[1]}]}").isEmpty());
    }

    @Test
    void nullAtPathGivesNoRecords() throws Exception {
        assertTrue(extract("data", "{\"data\":null}").isEmpty());
    }

    @Test
    void emptyBodyGivesNoRecords() {
        assertTrue(new RecordExtractor(new JsonPath("")).extract(MissingNode.getInstance()).isEmpty());
    }

    @Test
    void scalarAtPathFails() {
        ConnectException e = assertThrows(ConnectException.class, () -> extract("count", "{\"count\":3}"));

        assertTrue(e.getMessage().contains("path 'count'"), e.getMessage());
    }

    @Test
    void scalarAtRootFails() {
        assertThrows(ConnectException.class, () -> extract("", "\"hello\""));
    }

    private static List<String> extract(String path, String json) throws Exception {
        return new RecordExtractor(new JsonPath(path)).extract(MAPPER.readTree(json)).stream()
                .map(JsonNode::toString)
                .toList();
    }
}
