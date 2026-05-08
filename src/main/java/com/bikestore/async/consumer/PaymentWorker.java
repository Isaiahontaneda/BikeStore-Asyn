package com.bikestore.async.consumer;

import com.bikestore.async.model.OrderMessage;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;

/**
 * PaymentWorker: consume de orders.payment.queue.
 *
 * Flujo por mensaje:
 *  1. Incrementa contador de intentos para este pedidoId (ConcurrentHashMap).
 *  2. Simula cobro con 50 % de probabilidad de éxito.
 *  3. Si éxito  → basicAck, limpia contador.
 *  4. Si fallo y intentos < maxRetries → basicNack(requeue=true): el mensaje
 *     vuelve al inicio de la cola para el siguiente intento.
 *  5. Si fallo y intentos >= maxRetries → basicNack(requeue=false): RabbitMQ
 *     enruta automáticamente a orders.dlq.exchange → orders.dlq.
 */
@Component
public class PaymentWorker {

    private static final Logger log = LoggerFactory.getLogger(PaymentWorker.class);

    @Value("${bikestore.max-retries}")
    private int maxRetries;

    private final Random random = new Random();
    private final Map<String, Integer> intentosMap = new ConcurrentHashMap<>();

    @RabbitListener(queues = "${bikestore.queue.payment}",
                    containerFactory = "rabbitListenerContainerFactory")
    public void procesarPago(OrderMessage orden,
                              Channel channel,
                              @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        String pedidoId = orden.getPedidoId();
        int intento = intentosMap.merge(pedidoId, 1, Integer::sum);

        log.info("[PAYMENT-WORKER] pedidoId={} | timestamp={} | thread={} | Intento {}/{}",
                pedidoId, Instant.now(), Thread.currentThread().getName(), intento, maxRetries);

        boolean exitoso = random.nextDouble() >= 0.5;

        if (exitoso) {
            log.info("[PAYMENT-WORKER] pedidoId={} | timestamp={} | thread={} | COBRO EXITOSO | total=${}",
                    pedidoId, Instant.now(), Thread.currentThread().getName(), orden.getTotal());

            channel.basicAck(deliveryTag, false);
            intentosMap.remove(pedidoId);

        } else {
            log.warn("[PAYMENT-WORKER] pedidoId={} | timestamp={} | thread={} | COBRO FALLIDO en intento {}/{}",
                    pedidoId, Instant.now(), Thread.currentThread().getName(), intento, maxRetries);

            if (intento < maxRetries) {
                log.warn("[PAYMENT-WORKER] pedidoId={} | Reencolando para reintento...", pedidoId);
                channel.basicNack(deliveryTag, false, true);
            } else {
                log.error("[PAYMENT-WORKER] pedidoId={} | timestamp={} | thread={} | MAX REINTENTOS ({}) alcanzado. Enviando a DLQ.",
                        pedidoId, Instant.now(), Thread.currentThread().getName(), maxRetries);
                channel.basicNack(deliveryTag, false, false);
                intentosMap.remove(pedidoId);
            }
        }
    }
}
