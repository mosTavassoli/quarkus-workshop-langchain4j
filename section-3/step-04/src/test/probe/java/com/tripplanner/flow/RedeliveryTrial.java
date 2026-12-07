package com.tripplanner.flow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tripplanner.model.TripRequest;
import dev.streamjack.probe.AiServiceObserver.Invocation;
import dev.streamjack.probe.AiServiceObserver.ToolExecution;
import dev.streamjack.probe.FlowInInterceptor.KafkaObservation;
import dev.streamjack.probe.TrialRecorder;
import io.quarkus.test.junit.QuarkusTestProfile;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class RedeliveryTrial {
    static final ObjectMapper JSON = new ObjectMapper();
    static final Path FIRST_REPORT = Path.of("target", "probe-redelivery-first.json");
    static final Path REPORT = Path.of("target", "probe-redelivery-report.json");
    static final TripRequest TRIP = new TripRequest("Loire Valley", "2027-05-10", 1, "family", 4, "economy", "gardens");
    static final String GROUP = "zero-code-probe-redelivery";
    static final TopicPartition INPUT = new TopicPartition("flow-in", 0);
    static final TopicPartition OUTPUT = new TopicPartition("flow-out", 0);

    private RedeliveryTrial() {}

    public static class FirstProfile extends ZeroCodeProbeTest.KafkaProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            var config = new HashMap<>(super.getConfigOverrides());
            config.keySet().removeIf(key -> key.startsWith("quarkus.kafka.devservices."));
            config.putAll(Map.of(
                    "quarkus.kafka.devservices.enabled", "false",
                    "mp.messaging.incoming.flow-in.group.id", GROUP,
                    "mp.messaging.incoming.flow-in.enable.auto.commit", "false",
                    "mp.messaging.incoming.flow-in.commit-strategy", "ignore"));
            return config;
        }

        @Override
        public List<QuarkusTestProfile.TestResourceEntry> testResources() {
            return List.of(new TestResourceEntry(RedeliveryModelAndKafka.class));
        }
    }

    public static class SecondProfile extends FirstProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            var config = super.getConfigOverrides();
            config.put("mp.messaging.incoming.flow-in.pausable", "true");
            config.put("mp.messaging.incoming.flow-in.pausable.initially-paused", "true");
            config.put("mp.messaging.incoming.flow-in.pausable.late-subscription", "true");
            return config;
        }
    }

    public static class RedeliveryModelAndKafka extends ZeroCodeProbeTest.OpenAiStub {
        @Override
        public Map<String, String> start() {
            String bootstrap = bootstrap();
            var config = new HashMap<>(super.start());
            config.put("kafka.bootstrap.servers", bootstrap);
            return config;
        }
    }

    private static String bootstrap() {
        return Objects.requireNonNull(System.getProperty(RedeliveryBroker.BOOTSTRAP),
                "Select both redelivery tests and enable their broker with -Dprobe.redelivery=true");
    }

    static TrialRecorder.Report completed(TrialRecorder recorder, String requestId, String instanceId) {
        await().atMost(Duration.ofSeconds(10))
                .until(() -> recorder.snapshot(requestId, instanceId, "awaiting_approval").getCounts().acks() >= 1);
        return recorder.snapshot(requestId, instanceId, "awaiting_approval");
    }

    static KafkaObservation verifyDelivery(TrialRecorder.Report report) {
        var counts = report.getCounts();
        assertEquals(new TrialRecorder.Counts(1, 1, 0, 13, 13, 0, 3, 10, 10), counts);
        var delivery = report.events().stream().filter(event -> event.kind().equals("kafka_delivery"))
                .map(event -> (KafkaObservation) event.details()).findFirst().orElseThrow();
        assertEquals(delivery, report.events().stream().filter(event -> event.kind().equals("kafka_ack"))
                .findFirst().orElseThrow().details());
        assertEquals(INPUT.topic(), delivery.topic());
        assertEquals(INPUT.partition(), delivery.partition());
        assertEquals(report.requestId(), delivery.cloudEventId());
        assertEquals("kafka_delivery", report.events().getFirst().kind());

        var invocations = report.events().stream().filter(event -> event.kind().equals("ai_service_started"))
                .map(event -> (Invocation) event.details()).collect(Collectors.toSet());
        assertEquals(10, invocations.size());
        assertEquals(invocations, report.events().stream().filter(event -> event.kind().equals("ai_service_completed"))
                .map(event -> (Invocation) event.details()).collect(Collectors.toSet()));
        var tools = report.events().stream().filter(event -> event.kind().equals("tool_executed"))
                .map(event -> (ToolExecution) event.details()).toList();
        assertEquals(List.of("activate_skill", "activate_skill", "estimateRental"),
                tools.stream().map(ToolExecution::toolName).sorted().toList());
        assertTrue(tools.stream().map(ToolExecution::invocation).allMatch(invocations::contains));
        return delivery;
    }

    static BrokerState brokerState(long inputOffset, long outputRecords) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap()))) {
            String clusterId = admin.describeCluster().clusterId().get(10, TimeUnit.SECONDS);
            long start = admin.listOffsets(Map.of(INPUT, OffsetSpec.earliest())).partitionResult(INPUT)
                    .get(10, TimeUnit.SECONDS).offset();
            var ends = admin.listOffsets(Map.of(INPUT, OffsetSpec.latest(), OUTPUT, OffsetSpec.latest()))
                    .all().get(10, TimeUnit.SECONDS);
            long inputEnd = ends.get(INPUT).offset();
            long outputEnd = ends.get(OUTPUT).offset();
            var commits = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            assertEquals(inputOffset, start);
            assertEquals(start + 1, inputEnd, "The input log must contain exactly one record");
            assertEquals(outputRecords, outputEnd);
            assertFalse(commits.containsKey(INPUT), "The application group must not commit the input offset");
            return new BrokerState(clusterId, GROUP, start, inputEnd, outputEnd, null);
        }
    }

    static List<Output> readOutputs(int count) throws IOException {
        var results = new ArrayList<Output>();
        try (var reader = new KafkaConsumer<String, String>(Map.of("bootstrap.servers", bootstrap(),
                "key.deserializer", StringDeserializer.class, "value.deserializer", StringDeserializer.class,
                "enable.auto.commit", "false"))) {
            reader.assign(List.of(OUTPUT));
            reader.seek(OUTPUT, 0);
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (results.size() < count && System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(250))) {
                    var body = JSON.readTree(record.value());
                    var type = record.headers().lastHeader("ce_type");
                    results.add(new Output(record.topic(), record.partition(), record.offset(),
                            type == null ? null : new String(type.value(), StandardCharsets.UTF_8),
                            body.path("requestId").asText(), body.path("instanceId").asText(),
                            body.path("status").asText()));
                }
            }
        }
        assertEquals(count, results.size());
        return List.copyOf(results);
    }

    static void verifyOutput(Output output, TrialRecorder.Report report) {
        assertEquals("com.tripplanner.trip.approval.requested", output.eventType());
        assertEquals(report.requestId(), output.requestId());
        assertEquals(report.instanceId(), output.instanceId());
        assertEquals(report.status(), output.status());
    }

    static void write(Path path, Object report) throws IOException {
        Files.createDirectories(path.getParent());
        JSON.writerWithDefaultPrettyPrinter().writeValue(path.toFile(), report);
    }

    static Delivery delivery(int number, KafkaObservation input, BrokerState broker, Output output,
                             TrialRecorder.Report report) {
        long estimates = report.events().stream().filter(event -> event.kind().equals("tool_executed"))
                .map(event -> (ToolExecution) event.details())
                .filter(tool -> "estimateRental".equals(tool.toolName())).count();
        return new Delivery(number, input, broker, output, estimates, report);
    }

    record Delivery(int deliveryNumber, KafkaObservation input, BrokerState broker, Output flowOut,
                    long estimateRentalCalls, TrialRecorder.Report observations) {}

    record BrokerState(String clusterId, String consumerGroup, long flowInStartOffset, long flowInEndOffset,
                       long flowOutEndOffset, Long committedFlowInOffset) {}

    record Output(String topic, int partition, long offset, String eventType, String requestId,
                  String instanceId, String status) {}
}
