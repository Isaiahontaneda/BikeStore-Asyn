package com.bikestore.async.producer;

import com.bikestore.async.model.OrderMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;

/**
 * OrderProducer: genera el pedidoId, construye el OrderMessage
 * y lo publica en el fanout exchange.
 *
 * En un fanout exchange la routingKey es ignorada — RabbitMQ
 * enruta automáticamente a TODAS las colas vinculadas
 * (orders.payment.queue y orders.email.queue).
 */
@Service
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final RabbitTemplate rabbitTemplate;

    @Value("${bikestore.exchange}")
    private String ordersExchange;

    public OrderProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public OrderMessage publicarPedido(String clienteNombre, String clienteEmail, double total) {
        String pedidoId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        OrderMessage mensaje = new OrderMessage(pedidoId, clienteNombre, clienteEmail, total);

        log.info("[PRODUCER] pedidoId={} | timestamp={} | thread={} | Publicando en exchange '{}'",
                pedidoId, Instant.now(), Thread.currentThread().getName(), ordersExchange);

        rabbitTemplate.convertAndSend(ordersExchange, "", mensaje);

        log.info("[PRODUCER] pedidoId={} | Mensaje enrutado a orders.payment.queue y orders.email.queue",
                pedidoId);

        return mensaje;
    }
}
