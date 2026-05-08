package com.bikestore.async.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Topología de colas:
 *
 *   orders.exchange (fanout)
 *       ├──► orders.payment.queue  ──(x-dead-letter-exchange)──► orders.dlq.exchange ──► orders.dlq
 *       └──► orders.email.queue   ──(x-dead-letter-exchange)──► orders.dlq.exchange ──► orders.dlq
 *
 * El fanout exchange enruta el mismo mensaje a AMBAS colas simultáneamente.
 * Cuando PaymentWorker hace basicNack(requeue=false) tras 3 intentos,
 * RabbitMQ mueve el mensaje automáticamente a orders.dlq sin lógica adicional.
 */
@Configuration
public class RabbitMQConfig {

    @Value("${bikestore.exchange}")
    private String ordersExchange;

    @Value("${bikestore.queue.payment}")
    private String paymentQueue;

    @Value("${bikestore.queue.email}")
    private String emailQueue;

    @Value("${bikestore.queue.dlq}")
    private String dlqQueue;

    @Value("${bikestore.exchange.dlq}")
    private String dlqExchange;

    // ── Exchanges ──────────────────────────────────────────────────────────

    @Bean
    public FanoutExchange ordersExchange() {
        return new FanoutExchange(ordersExchange, true, false);
    }

    @Bean
    public DirectExchange dlqExchange() {
        return new DirectExchange(dlqExchange, true, false);
    }

    // ── Queues ─────────────────────────────────────────────────────────────

    @Bean
    public Queue paymentQueue() {
        return QueueBuilder.durable(paymentQueue)
                .withArgument("x-dead-letter-exchange", dlqExchange)
                .withArgument("x-dead-letter-routing-key", dlqQueue)
                .build();
    }

    @Bean
    public Queue emailQueue() {
        return QueueBuilder.durable(emailQueue)
                .withArgument("x-dead-letter-exchange", dlqExchange)
                .withArgument("x-dead-letter-routing-key", dlqQueue)
                .build();
    }

    @Bean
    public Queue dlqQueue() {
        return QueueBuilder.durable(dlqQueue).build();
    }

    // ── Bindings ───────────────────────────────────────────────────────────

    @Bean
    public Binding paymentBinding(Queue paymentQueue, FanoutExchange ordersExchange) {
        return BindingBuilder.bind(paymentQueue).to(ordersExchange);
    }

    @Bean
    public Binding emailBinding(Queue emailQueue, FanoutExchange ordersExchange) {
        return BindingBuilder.bind(emailQueue).to(ordersExchange);
    }

    @Bean
    public Binding dlqBinding(Queue dlqQueue, DirectExchange dlqExchange) {
        return BindingBuilder.bind(dlqQueue).to(dlqExchange).with(dlqQueue.getName());
    }

    // ── Serialización y Template ───────────────────────────────────────────

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory cf) {
        RabbitTemplate t = new RabbitTemplate(cf);
        t.setMessageConverter(jsonMessageConverter());
        return t;
    }

    /**
     * MANUAL acknowledge mode: los workers deciden explícitamente
     * cuándo hacer ack o nack, lo que habilita el control de reintentos.
     */
    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory cf) {
        SimpleRabbitListenerContainerFactory f = new SimpleRabbitListenerContainerFactory();
        f.setConnectionFactory(cf);
        f.setMessageConverter(jsonMessageConverter());
        f.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        return f;
    }
}
