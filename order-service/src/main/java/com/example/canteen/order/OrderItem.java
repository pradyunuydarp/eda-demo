package com.example.canteen.order;

import java.math.BigDecimal;

public record OrderItem(String name, int quantity, BigDecimal price) {

    BigDecimal subtotal() {
        return price.multiply(BigDecimal.valueOf(quantity));
    }
}
