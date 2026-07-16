package com.pooranjoyb.product.service.messaging;

import com.rabbitmq.client.Channel;
import com.pooranjoyb.product.service.product.service.ProductService;
import com.pooranjoyb.shared.contracts.OrderCreatedEvent;
import com.pooranjoyb.shared.messaging.QueueNames;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitHandler;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.listener.api.RabbitListenerErrorHandler;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;
import java.io.IOException;

@Service
@Slf4j
@RequiredArgsConstructor
@RabbitListener(queues = QueueNames.ORDER_CREATED_QUEUE, ackMode = org.springframework.amqp.core.AcknowledgeMode.MANUAL)
public class OrderEventConsumer {

    private final ProductService productService;

    @RabbitHandler
    public void consumeOrderEvent(
            OrderCreatedEvent orderCreatedEvent,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long tag
    ) {
        try {
            log.debug("Order-service Consumer invoked");
            productService.consumeOrder(orderCreatedEvent);
            log.debug("Order consumed : {}", orderCreatedEvent);
            channel.basicAck(tag, false);
        } catch (Exception e) {
            log.error("Failed to process order event: {}", orderCreatedEvent, e);
            try {
                channel.basicNack(tag, false, true);
            } catch (IOException ioException) {
                log.error("Failed to nack message", ioException);
            }
        }
    }
}
