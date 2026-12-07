package com.tripplanner.flow;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Owns Kafka outside the Quarkus test profiles so both app boots share one log. */
public class RedeliveryBroker implements LauncherSessionListener {
    static final String BOOTSTRAP = "probe.redelivery.bootstrap";
    static final String IMAGE = "apache/kafka-native:4.2.0";
    private KafkaContainer broker;

    @Override
    public void launcherSessionOpened(LauncherSession session) {
        if (!Boolean.getBoolean("probe.redelivery")) {
            return;
        }
        try {
            Files.deleteIfExists(RedeliveryTrial.FIRST_REPORT);
            Files.deleteIfExists(RedeliveryTrial.REPORT);
            broker = new KafkaContainer(IMAGE);
            broker.start();
            try (var admin = Admin.create(Map.of("bootstrap.servers", broker.getBootstrapServers()))) {
                admin.createTopics(List.of(new NewTopic("flow-in", 1, (short) 1),
                        new NewTopic("flow-out", 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            }
            System.setProperty(BOOTSTRAP, broker.getBootstrapServers());
        } catch (Exception e) {
            launcherSessionClosed(session);
            throw new IllegalStateException("Could not start the disposable redelivery broker", e);
        }
    }

    @Override
    public void launcherSessionClosed(LauncherSession session) {
        if (broker != null) {
            System.clearProperty(BOOTSTRAP);
            broker.stop();
            broker = null;
        }
    }
}
