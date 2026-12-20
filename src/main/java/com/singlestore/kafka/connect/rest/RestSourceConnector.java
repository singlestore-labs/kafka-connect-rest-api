package com.singlestore.kafka.connect.rest;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka Connect source connector that reads records from a REST API.
 *
 * <p>Use it in SingleStore as {@code LOAD DATA CONNECTOR 'RestSourceConnector'}.
 */
public class RestSourceConnector extends SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(RestSourceConnector.class);

    private Map<String, String> props;

    @Override
    public String version() {
        return Version.get();
    }

    @Override
    public void start(Map<String, String> props) {
        // Fail fast on bad settings, before any task starts.
        RestSourceConnectorConfig config = new RestSourceConnectorConfig(props);
        this.props = new HashMap<>(props);
        log.info("Starting REST source connector {} for {} ({}={}, {}={})",
                version(), config.urlTemplate(),
                RestSourceConnectorConfig.FETCH_MODE, config.fetchMode(),
                RestSourceConnectorConfig.PAGINATION_TYPE, config.paginationType());
    }

    @Override
    public Class<? extends Task> taskClass() {
        return RestSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        // One endpoint is one stream with one source partition, and two tasks must never emit
        // the same source partition. So exactly one task reads it, whatever tasks.max says.
        if (maxTasks > 1) {
            log.warn("tasks.max is {}, but this connector always uses one task per endpoint", maxTasks);
        }
        return List.of(props);
    }

    @Override
    public void stop() {
        log.info("Stopping REST source connector");
    }

    @Override
    public ConfigDef config() {
        return RestSourceConnectorConfig.configDef();
    }
}
