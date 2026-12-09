package school.sorokin.warehouse_service;

public record Order(
        String orderId,
        String product,
        Integer quantity,
        OrderStatus status
) { }

