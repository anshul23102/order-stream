package com.pooranjoyb.order.service.core.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import com.pooranjoyb.shared.messaging.QueueNames;

@Configuration
public class RabbitMQConfig {

    private static final String ORDERS_EXCHANGE = "orders.exchange";
    private static final String ORDER_ROUTING_KEY = "order.*";
    private static final long MESSAGE_TTL = 86400000; // 24 hours

    @Bean
    public DirectExchange ordersExchange() {
        return new DirectExchange(ORDERS_EXCHANGE, true, false);
    }

    @Bean
    public Queue orderCreatedQueue() {
        return QueueBuilder.durable(QueueNames.ORDER_CREATED_QUEUE)
                .withArgument("x-message-ttl", MESSAGE_TTL)
                .build();
    }

    @Bean
    public Queue productReservedQueue() {
        return QueueBuilder.durable(QueueNames.PRODUCT_RESERVED_QUEUE)
                .withArgument("x-message-ttl", MESSAGE_TTL)
                .build();
    }

    @Bean
    public Queue productReservationResultQueue() {
        return QueueBuilder.durable(QueueNames.PRODUCT_RESERVATION_RESULT_QUEUE)
                .withArgument("x-message-ttl", MESSAGE_TTL)
                .build();
    }

    @Bean
    public Binding orderCreatedBinding() {
        return BindingBuilder.bind(orderCreatedQueue())
                .to(ordersExchange())
                .with(ORDER_ROUTING_KEY);
    }

    @Bean
    public Binding productReservedBinding() {
        return BindingBuilder.bind(productReservedQueue())
                .to(ordersExchange())
                .with(ORDER_ROUTING_KEY);
    }

    @Bean
    public Binding productReservationResultBinding() {
        return BindingBuilder.bind(productReservationResultQueue())
                .to(ordersExchange())
                .with(ORDER_ROUTING_KEY);
    }

    @Bean
    public JacksonJsonMessageConverter messageConverter() {
        return new JacksonJsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(
            ConnectionFactory connectionFactory,
            JacksonJsonMessageConverter messageConverter
    ) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
        rabbitTemplate.setMessageConverter(messageConverter);
        return rabbitTemplate;
    }
}