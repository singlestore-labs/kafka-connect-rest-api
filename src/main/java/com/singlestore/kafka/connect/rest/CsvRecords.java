package com.singlestore.kafka.connect.rest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.connect.errors.ConnectException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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

    private final char delimiter;
    private final char quote;
    private final boolean printableOnly;

    /**
     * @param printableOnly drop every character that is not printable ASCII or whitespace
     *                      before parsing (the Pigment workaround from the Airflow operator)
     */
    CsvRecords(char delimiter, char quote, boolean printableOnly) {
        this.delimiter = delimiter;
        this.quote = quote;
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

        List<List<String>> rows = rows(text);
        List<JsonNode> records = new ArrayList<>();
        if (rows.isEmpty()) {
            return records;
        }
        List<String> header = rows.get(0);
        for (int r = 1; r < rows.size(); r++) {
            List<String> values = rows.get(r);
            if (values.size() > header.size()) {
                throw new ConnectException("CSV row " + (r + 1) + " has " + values.size()
                        + " values but the header has " + header.size() + " columns");
            }
            ObjectNode record = JsonNodeFactory.instance.objectNode();
            for (int c = 0; c < header.size(); c++) {
                if (c < values.size()) {
                    record.put(header.get(c), values.get(c));
                } else {
                    record.putNull(header.get(c));
                }
            }
            records.add(record);
        }
        return records;
    }

    /** Splits the text into rows of values, skipping blank lines. */
    private List<List<String>> rows(String text) {
        List<List<String>> rows = new ArrayList<>();
        List<String> row = new ArrayList<>();
        StringBuilder value = new StringBuilder();
        boolean inQuotes = false;
        boolean rowHasContent = false;

        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (inQuotes) {
                if (c == quote) {
                    if (i + 1 < text.length() && text.charAt(i + 1) == quote) {
                        value.append(quote);
                        i++;
                    } else {
                        inQuotes = false;
                    }
                } else {
                    value.append(c);
                }
            } else if (c == quote && value.length() == 0) {
                inQuotes = true;
                rowHasContent = true;
            } else if (c == delimiter) {
                row.add(value.toString());
                value.setLength(0);
                rowHasContent = true;
            } else if (c == '\n' || c == '\r') {
                if (c == '\r' && i + 1 < text.length() && text.charAt(i + 1) == '\n') {
                    i++;
                }
                if (rowHasContent || value.length() > 0) {
                    row.add(value.toString());
                    rows.add(row);
                }
                row = new ArrayList<>();
                value.setLength(0);
                rowHasContent = false;
            } else {
                value.append(c);
            }
        }
        if (inQuotes) {
            throw new ConnectException("CSV response ends inside a quoted value");
        }
        if (rowHasContent || value.length() > 0) {
            row.add(value.toString());
            rows.add(row);
        }
        return rows;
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
