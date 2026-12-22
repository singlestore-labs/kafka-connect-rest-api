package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CsvRecordsTest {

    @Test
    void turnsEachRowIntoAnObjectKeyedByTheHeader() {
        assertEquals(List.of("{\"id\":\"1\",\"name\":\"Ada\"}", "{\"id\":\"2\",\"name\":\"Zoë\"}"),
                parse(',', "id,name\n1,Ada\n2,Zoë\n"));
    }

    @Test
    void handlesQuotesDelimitersAndLineBreaksInsideValues() {
        assertEquals(List.of("{\"id\":\"1\",\"note\":\"a, \\\"quoted\\\"\\nline\"}"),
                parse(',', "id,note\r\n1,\"a, \"\"quoted\"\"\nline\"\r\n"));
    }

    @Test
    void usesTheConfiguredDelimiter() {
        assertEquals(List.of("{\"a\":\"1\",\"b\":\"x,y\"}"), parse(';', "a;b\n1;x,y"));
    }

    @Test
    void skipsBlankLinesAndAByteOrderMark() {
        assertEquals(List.of("{\"a\":\"1\"}", "{\"a\":\"2\"}"), parse(',', "\uFEFFa\n\n1\n\n2\n\n"));
    }

    @Test
    void shortRowsGetNullsAndEmptyValuesStayEmpty() {
        assertEquals(List.of("{\"a\":\"1\",\"b\":null}", "{\"a\":\"\",\"b\":\"\"}"), parse(',', "a,b\n1\n,\n"));
    }

    @Test
    void rejectsRowsWithMoreValuesThanTheHeader() {
        ConnectException e = assertThrows(ConnectException.class, () -> parse(',', "a\n1,2\n"));

        assertTrue(e.getMessage().contains("line: 2"), e.getMessage());
    }

    @Test
    void rejectsAnUnclosedQuote() {
        assertThrows(ConnectException.class, () -> parse(',', "a\n\"open\n"));
    }

    @Test
    void emptyBodyHasNoRecords() {
        assertTrue(parse(',', "").isEmpty());
        assertTrue(parse(',', "a,b\n").isEmpty());
    }

    @Test
    void canDropCharactersThatAreNotPrintableAscii() {
        List<JsonNode> records = new CsvRecords(';', '"', true)
                .parse("a;b\n1\u0000;Zo\u00eb\u0007\n".getBytes(StandardCharsets.UTF_8));

        assertEquals("{\"a\":\"1\",\"b\":\"Zo\"}", records.get(0).toString());
    }

    private static List<String> parse(char delimiter, String csv) {
        return new CsvRecords(delimiter, '"', false).parse(csv.getBytes(StandardCharsets.UTF_8)).stream()
                .map(JsonNode::toString)
                .toList();
    }
}
