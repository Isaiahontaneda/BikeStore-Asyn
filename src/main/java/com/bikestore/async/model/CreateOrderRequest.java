package com.bikestore.async.model;

/**
 * DTO recibido por el endpoint POST /api/orders desde el frontend.
 */
public class CreateOrderRequest {
    private String clienteNombre;
    private String clienteEmail;
    private double total;

    public CreateOrderRequest() {}

    public String getClienteNombre()       { return clienteNombre; }
    public void setClienteNombre(String v) { this.clienteNombre = v; }
    public String getClienteEmail()        { return clienteEmail; }
    public void setClienteEmail(String v)  { this.clienteEmail = v; }
    public double getTotal()               { return total; }
    public void setTotal(double v)         { this.total = v; }
}
