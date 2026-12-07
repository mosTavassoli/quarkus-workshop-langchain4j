package dev.streamjack.probe;

import io.smallrye.common.annotation.Identifier;
import io.smallrye.reactive.messaging.IncomingInterceptor;
import io.smallrye.reactive.messaging.ce.IncomingCloudEventMetadata;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Message;

@ApplicationScoped
@Identifier("flow-in")
public class FlowInInterceptor implements IncomingInterceptor {
    @Inject
    TrialRecorder recorder;

    @Override
    public Message<?> afterMessageReceive(Message<?> message) {
        observe("kafka_delivery", message, null);
        return message;
    }

    @Override
    public void onMessageAck(Message<?> message) {
        observe("kafka_ack", message, null);
    }

    @Override
    public void onMessageNack(Message<?> message, Throwable failure) {
        observe("kafka_nack", message, failure);
    }

    private void observe(String kind, Message<?> message, Throwable failure) {
        message.getMetadata(IncomingKafkaRecordMetadata.class).ifPresent(kafka -> {
            var cloudEvent = message.getMetadata(IncomingCloudEventMetadata.class).orElse(null);
            recorder.record(kind, new KafkaObservation(kafka.getChannel(), kafka.getTopic(), kafka.getPartition(),
                    kafka.getOffset(), cloudEvent == null ? null : cloudEvent.getId(),
                    failure == null ? null : failure.getClass().getName()));
        });
    }

    public record KafkaObservation(String channel, String topic, int partition, long offset,
                                   String cloudEventId, String errorType) {}
}
