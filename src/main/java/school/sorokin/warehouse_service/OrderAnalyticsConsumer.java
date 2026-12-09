package school.sorokin.warehouse_service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderAnalyticsConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(OrderAnalyticsConsumer.class);

    @KafkaListener(
            topics = "orders",
            groupId = "analytics-group"
    )
    public void collectAnalytics(
            ConsumerRecord<String, Order> record
    ) {
        log.info(
                "Analytics received order: order={}, key={}, partition={}, offset={}",
                record.value(),
                record.key(),
                record.partition(),
                record.offset()
        );
    }
}
