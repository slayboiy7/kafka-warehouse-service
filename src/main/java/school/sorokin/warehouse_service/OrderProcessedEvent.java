package school.sorokin.warehouse_service;

public record OrderProcessedEvent(
        String orderId,
        WarehouseStatus warehouseStatus
) {
}
