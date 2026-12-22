package com.singlestore.kafka.connect.rest;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.source.SourceConnector;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestSourceConnectorTest {

    private static final Map<String, String> PROPS = Map.of(
            "rest.url", "https://api.example.com/items",
            "tasks.max", "4");

    @Test
    void createsExactlyOneTaskWithTheConnectorSettings() {
        RestSourceConnector connector = new RestSourceConnector();
        connector.start(PROPS);

        List<Map<String, String>> taskConfigs = connector.taskConfigs(4);

        assertEquals(List.of(PROPS), taskConfigs);
        assertEquals(RestSourceTask.class, connector.taskClass());
    }

    @Test
    void rejectsInvalidSettingsAtStart() {
        assertThrows(ConfigException.class, () -> new RestSourceConnector().start(Map.of("rest.url", "nope")));
    }

    @Test
    void reportsTheBuildVersion() {
        assertNotEquals("unknown", new RestSourceConnector().version());
        assertEquals(new RestSourceConnector().version(), new RestSourceTask().version());
    }

    @Test
    void exposesAllSettings() {
        assertTrue(new RestSourceConnector().config().names().containsAll(List.of(
                "rest.url", "rest.records.path", "rest.fetch.mode", "rest.repeat.interval.ms",
                "rest.connect.timeout.ms", "rest.request.timeout.ms", "kafka.topic")));
    }

    @Test
    void isRegisteredForServiceLoaderDiscovery() {
        // Kafka Connect runtimes discover connectors by short name ('RestSourceConnector') via ServiceLoader.
        assertTrue(ServiceLoader.load(SourceConnector.class).stream()
                .anyMatch(provider -> provider.type() == RestSourceConnector.class));
    }
}
