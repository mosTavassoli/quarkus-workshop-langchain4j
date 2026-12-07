package dev.streamjack.probe;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.enterprise.context.ApplicationScoped;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@ApplicationScoped
public class TrialRecorder {
    private final List<Event> events = new ArrayList<>();

    public synchronized void reset() {
        events.clear();
    }

    synchronized void record(String kind, Object details) {
        events.add(new Event(Instant.now().toString(), kind, details));
    }

    public synchronized Report snapshot(String requestId, String instanceId, String status) {
        return new Report(requestId, instanceId, status, List.copyOf(events));
    }

    public void writeJson(Path path, Report report) throws IOException {
        Files.createDirectories(path.toAbsolutePath().getParent());
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(path.toFile(), report);
    }

    public record Event(String timestamp, String kind, Object details) {}

    public record Report(String requestId, String instanceId, String status, List<Event> events) {
        public long count(String kind) {
            return events.stream().filter(event -> event.kind().equals(kind)).count();
        }

        public Counts getCounts() {
            return new Counts(count("kafka_delivery"), count("kafka_ack"), count("kafka_nack"),
                    count("model_request"), count("model_response"), count("model_error"),
                    count("tool_executed"), count("ai_service_started"), count("ai_service_completed"));
        }
    }

    public record Counts(long deliveries, long acks, long nacks, long modelCalls, long modelResponses,
                         long modelErrors, long toolCalls, long aiServicesStarted, long aiServicesCompleted) {}
}
