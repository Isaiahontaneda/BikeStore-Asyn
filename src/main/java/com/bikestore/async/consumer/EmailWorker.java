package com.bikestore.async.consumer;

import com.bikestore.async.model.OrderMessage;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Instant;

/**
 * EmailWorker: consume de orders.email.queue, independiente de PaymentWorker.
 *
 * Ambos workers reciben el mismo mensaje original del fanout exchange.
 * El mensaje llega con paymentStatus=PENDING porque fue publicado antes
 * de que PaymentWorker lo procese.
 *
 * Comportamiento:
 * - paymentStatus=PAID  → simula envío de email de confirmación.
 * - paymentStatus!=PAID → registra el evento y descarta (no envía email).
 *
 * En una arquitectura de producción, EmailWorker estaría suscrito a un
 * segundo exchange de eventos (payment.confirmed) publicado por PaymentWorker
 * tras un cobro exitoso — implementando coreografía de sagas. Para este
 * ejercicio, la evaluación del status en el mensaje original es suficiente.
 */
@Component
public class EmailWorker {

    private static final Logger log = LoggerFactory.getLogger(EmailWorker.class);

    @RabbitListener(queues = "${bikestore.queue.email}",
                    containerFactory = "rabbitListenerContainerFactory")
    public void procesarEmail(OrderMessage orden,
                               Channel channel,
                               @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        String pedidoId = orden.getPedidoId();

        log.info("[EMAIL-WORKER] pedidoId={} | timestamp={} | thread={} | Mensaje recibido | paymentStatus={}",
                pedidoId, Instant.now(), Thread.currentThread().getName(), orden.getPaymentStatus());

        if (orden.getPaymentStatus() == OrderMessage.PaymentStatus.PAID) {
            log.info("[EMAIL-WORKER] pedidoId={} | timestamp={} | thread={} | Enviando email a: {} | total=${}",
                    pedidoId, Instant.now(), Thread.currentThread().getName(),
                    orden.getClienteEmail(), orden.getTotal());

            simularEnvio(orden);

            log.info("[EMAIL-WORKER] pedidoId={} | timestamp={} | thread={} | EMAIL ENVIADO correctamente",
                    pedidoId, Instant.now(), Thread.currentThread().getName());
        } else {
            log.info("[EMAIL-WORKER] pedidoId={} | timestamp={} | thread={} | paymentStatus={} — email NO enviado",
                    pedidoId, Instant.now(), Thread.currentThread().getName(), orden.getPaymentStatus());
        }

        channel.basicAck(deliveryTag, false);
    }

    private void simularEnvio(OrderMessage orden) {
        try { Thread.sleep(40); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        log.debug("[EMAIL-WORKER] [SIMULADO] Para: {} | Asunto: 'Pedido {} confirmado' | ${}",
                orden.getClienteEmail(), orden.getPedidoId(), orden.getTotal());
    }
}
