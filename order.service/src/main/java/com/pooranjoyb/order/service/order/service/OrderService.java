package com.pooranjoyb.order.service.order.service;

import com.pooranjoyb.order.service.order.dto.OrderRequestDto;
import com.pooranjoyb.order.service.order.dto.OrderResponseDto;
import com.pooranjoyb.order.service.order.entity.Order;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface OrderService {

    OrderResponseDto createOrder(OrderRequestDto orderRequestDto);
    CompletableFuture<Void> publishOrderEventAsync(Order order);
    List<OrderResponseDto> getOrders();
    OrderResponseDto getOrderById(Long id);
    void deleteOrderById(Long id);
    OrderResponseDto updateOrderById(Long id, OrderRequestDto orderRequestDto);
}