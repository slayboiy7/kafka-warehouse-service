package school.sorokin.warehouse_service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class OrderKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderKafkaConsumer.class);
    private final WarehouseResultProducer resultProducer;
    private static final int AVAILABLE_QUANTITY = 10;
    private final Set<String> processedOrderIds = ConcurrentHashMap.newKeySet();

    public OrderKafkaConsumer(
            WarehouseResultProducer resultProducer
    ) {
        this.resultProducer = resultProducer;
    }


    @KafkaListener(topics = "orders")
    public void consumeOrder(
            ConsumerRecord<String, Order> record,
            Acknowledgment acknowledgment
    ) {
        Order order = record.value();
        String orderId = order.orderId();

        log.info(
                "Received order: order={}, key={}, partition={}, offset={}",
                record.value(),
                record.key(),
                record.partition(),
                record.offset()
        );

        if (processedOrderIds.contains(orderId)) {
            log.warn("Duplicate order: orderId={}", orderId);

            acknowledgment.acknowledge();
            return;
        }

        if (order.quantity() == null || order.quantity() <= 0) {
            reject(order, "INVALID_QUANTITY");
            acknowledgment.acknowledge();
            return;
        }

        if (order.quantity() > AVAILABLE_QUANTITY) {
            reject(order, "NOT_ENOUGH_STOCK");
            acknowledgment.acknowledge();
            return;
        }

        process(order);

        OrderProcessedEvent event = new OrderProcessedEvent(
                order.orderId(),
                WarehouseStatus.PROCESSED
        );

        resultProducer.sendProcessed(event);

        processedOrderIds.add(orderId);
        acknowledgment.acknowledge();

        log.info(
                "Order acknowledged: partition={}, offset={}",
                record.partition(),
                record.offset()
        );

    }

    private void process(Order order) {
        log.info("Processing order: {}", order);

        if (order.quantity() <= 0) {
            throw new IllegalArgumentException("Quantity must be positive " +
                    order.quantity());
        }
        log.info("Order processed successfully: id={}", order.orderId());

    }

    private void reject(Order order, String reason) {
        log.warn(
                "Order rejected: orderId={}, reason={}",
                order.orderId(),
                reason
        );

        OrderProcessedEvent event = new OrderProcessedEvent(
                order.orderId(),
                WarehouseStatus.REJECTED
        );

        resultProducer.sendRejected(event);
    }

}
