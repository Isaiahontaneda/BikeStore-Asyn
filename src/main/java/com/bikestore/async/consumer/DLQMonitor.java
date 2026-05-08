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
 * DLQMonitor: consume de orders.dlq para análisis offline.
 *
 * Recibe mensajes que fallaron tras 3 intentos en PaymentWorker.
 * En producción este componente notificaría al equipo de operaciones
 * y registraría el fallo en base de datos para revisión manual.
 */
@Component
public class DLQMonitor {

    private static final Logger log = LoggerFactory.getLogger(DLQMonitor.class);

    @RabbitListener(queues = "${bikestore.queue.dlq}",
                    containerFactory = "rabbitListenerContainerFactory")
    public void procesarFallido(OrderMessage orden,
                                 Channel channel,
                                 @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        log.error("╔══════════════════════════════════════════════════════╗");
        log.error("║           MENSAJE EN DEAD-LETTER QUEUE               ║");
        log.error("╠══════════════════════════════════════════════════════╣");
        log.error("║ [DLQ] pedidoId={}",    orden.getPedidoId());
        log.error("║ [DLQ] timestamp={}",   Instant.now());
        log.error("║ [DLQ] thread={}",      Thread.currentThread().getName());
        log.error("║ [DLQ] cliente={}",     orden.getClienteNombre());
        log.error("║ [DLQ] email={}",       orden.getClienteEmail());
        log.error("║ [DLQ] total=${}",      orden.getTotal());
        log.error("║ [DLQ] ACCION: revision manual requerida              ║");
        log.error("╚══════════════════════════════════════════════════════╝");

        channel.basicAck(deliveryTag, false);
    }
}
