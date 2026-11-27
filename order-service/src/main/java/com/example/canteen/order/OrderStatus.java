package com.example.canteen.order;

/**
 * The life of an order. Only events move it forward:
 *
 * <pre>
 *   PENDING --PaymentApproved--> PAID --OrderReady--> READY
 *   PENDING --PaymentDeclined--> DECLINED
 * </pre>
 */
public enum OrderStatus {
    PENDING, PAID, DECLINED, READY
}
