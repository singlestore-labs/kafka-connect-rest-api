package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvParser;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import org.apache.kafka.connect.errors.ConnectException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Parses a CSV response into one JSON object per row, keyed by the header row. Values are
 * strings; a row with fewer values than the header gets nulls for the rest.
 *
 * <p>Follows the usual CSV rules: a value in quotes may contain the delimiter, line breaks and
 * doubled quotes ({@code ""} for one quote). Blank lines and a leading byte-order mark are
 * skipped.
 */
final class CsvRecords {

    private final ObjectReader reader;
    private final boolean printableOnly;

    /**
     * @param printableOnly drop every character that is not printable ASCII or whitespace
     *                      before parsing (the Pigment workaround from the Airflow operator)
     */
    CsvRecords(char delimiter, char quote, boolean printableOnly) {
        CsvSchema schema = CsvSchema.emptySchema()
                .withHeader()
                .withColumnSeparator(delimiter)
                .withQuoteChar(quote)
                .withoutEscapeChar();
        this.reader = CsvMapper.builder()
                .enable(CsvParser.Feature.SKIP_EMPTY_LINES)
                .enable(CsvParser.Feature.INSERT_NULLS_FOR_MISSING_COLUMNS)
                .disable(CsvParser.Feature.ALLOW_TRAILING_COMMA)
                .build()
                .readerFor(JsonNode.class)
                .with(schema);
        this.printableOnly = printableOnly;
    }

    List<JsonNode> parse(byte[] body) {
        String text = new String(body, StandardCharsets.UTF_8);
        if (text.startsWith("\uFEFF")) {
            text = text.substring(1);
        }
        if (printableOnly) {
            text = printable(text);
        }
        if (text.isBlank()) {
            return List.of();
        }

        try (MappingIterator<JsonNode> rows = reader.readValues(text)) {
            return rows.readAll();
        } catch (IOException e) {
            throw new ConnectException("Failed to parse CSV response: " + e.getMessage(), e);
        }
    }

    /** Keeps printable ASCII and whitespace, like Python's string.printable. */
    private static String printable(String text) {
        StringBuilder out = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if ((c >= 0x20 && c <= 0x7E) || c == '\t' || c == '\n' || c == '\r' || c == 0x0B || c == 0x0C) {
                out.append(c);
            }
        }
        return out.toString();
    }
}
