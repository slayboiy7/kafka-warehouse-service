package school.sorokin.warehouse_service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class WarehouseResultProducer {

    private static final Logger log =
            LoggerFactory.getLogger(WarehouseResultProducer.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public WarehouseResultProducer(
            KafkaTemplate<String, Object> kafkaTemplate
    ) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendProcessed(OrderProcessedEvent event) {
        var result = kafkaTemplate
                .send(
                        "orders.processed",
                        event.orderId(),
                        event
                )
                .join();

        var metadata = result.getRecordMetadata();

        log.info(
                "Processed event sent: orderId={}, partition={}, offset={}",
                event.orderId(),
                metadata.partition(),
                metadata.offset()
        );
    }

    public void sendRejected(OrderProcessedEvent event) {
        var result = kafkaTemplate
                .send(
                        "orders.rejected",
                        event.orderId(),
                        event
                )
                .join();

        var metadata = result.getRecordMetadata();

        log.info(
                "Rejected event sent: orderId={}, partition={}, offset={}",
                event.orderId(),
                metadata.partition(),
                metadata.offset()
        );
    }
}