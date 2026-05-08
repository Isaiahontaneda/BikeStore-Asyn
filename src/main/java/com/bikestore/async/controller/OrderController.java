package com.bikestore.async.controller;

import com.bikestore.async.model.CreateOrderRequest;
import com.bikestore.async.model.OrderMessage;
import com.bikestore.async.producer.OrderProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;

/**
 * OrderController: expone POST /api/orders.
 *
 * Retorna HTTP 202 Accepted inmediatamente.
 * El procesamiento (cobro + email) ocurre de forma asíncrona en los workers.
 */
@RestController
@RequestMapping("/api/orders")
@CrossOrigin(origins = "*")
public class OrderController {

    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> crearPedido(@RequestBody CreateOrderRequest req) {

        log.info("[CONTROLLER] timestamp={} | thread={} | Nueva solicitud: cliente={}",
                Instant.now(), Thread.currentThread().getName(), req.getClienteNombre());

        if (req.getClienteNombre() == null || req.getClienteNombre().isBlank())
            return ResponseEntity.badRequest().body(Map.of("error", "clienteNombre requerido"));
        if (req.getClienteEmail() == null || req.getClienteEmail().isBlank())
            return ResponseEntity.badRequest().body(Map.of("error", "clienteEmail requerido"));
        if (req.getTotal() <= 0)
            return ResponseEntity.badRequest().body(Map.of("error", "total debe ser mayor a 0"));

        OrderMessage msg = orderProducer.publicarPedido(
                req.getClienteNombre(), req.getClienteEmail(), req.getTotal());

        log.info("[CONTROLLER] pedidoId={} | HTTP 202 enviado", msg.getPedidoId());

        return ResponseEntity.accepted().body(Map.of(
                "pedidoId",  msg.getPedidoId(),
                "status",    "ACCEPTED",
                "mensaje",   "Pedido recibido. El cobro y confirmacion se procesan de forma asincrona.",
                "timestamp", Instant.now().toString()
        ));
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "UP", "app", "BikeStore Async v1.0"));
    }
}
