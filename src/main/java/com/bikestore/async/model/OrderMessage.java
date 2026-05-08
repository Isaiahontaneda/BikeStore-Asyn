package com.bikestore.async.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import java.time.LocalDateTime;

/**
 * Mensaje publicado en el broker por OrderProducer.
 * Ambos workers (PaymentWorker y EmailWorker) deserializan este objeto.
 */
public class OrderMessage {

    private String pedidoId;
    private String clienteNombre;
    private String clienteEmail;
    private double total;
    private PaymentStatus paymentStatus;
    private int intentosPago;

    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime timestamp;

    public enum PaymentStatus { PENDING, PAID, FAILED }

    // Constructor vacío requerido por Jackson
    public OrderMessage() {}

    public OrderMessage(String pedidoId, String clienteNombre, String clienteEmail, double total) {
        this.pedidoId      = pedidoId;
        this.clienteNombre = clienteNombre;
        this.clienteEmail  = clienteEmail;
        this.total         = total;
        this.paymentStatus = PaymentStatus.PENDING;
        this.intentosPago  = 0;
        this.timestamp     = LocalDateTime.now();
    }

    public String getPedidoId()                    { return pedidoId; }
    public void setPedidoId(String v)              { this.pedidoId = v; }
    public String getClienteNombre()               { return clienteNombre; }
    public void setClienteNombre(String v)         { this.clienteNombre = v; }
    public String getClienteEmail()                { return clienteEmail; }
    public void setClienteEmail(String v)          { this.clienteEmail = v; }
    public double getTotal()                       { return total; }
    public void setTotal(double v)                 { this.total = v; }
    public PaymentStatus getPaymentStatus()        { return paymentStatus; }
    public void setPaymentStatus(PaymentStatus v)  { this.paymentStatus = v; }
    public int getIntentosPago()                   { return intentosPago; }
    public void setIntentosPago(int v)             { this.intentosPago = v; }
    public LocalDateTime getTimestamp()            { return timestamp; }
    public void setTimestamp(LocalDateTime v)      { this.timestamp = v; }

    @Override
    public String toString() {
        return String.format("OrderMessage{pedidoId='%s', cliente='%s', total=%.2f, status=%s}",
                pedidoId, clienteNombre, total, paymentStatus);
    }
}
