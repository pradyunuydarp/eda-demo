package com.example.canteen.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Only the HTTP layer; OrderService is a mock. */
@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    MockMvc mvc;

    @MockitoBean
    OrderService orders;

    @Test
    void placingAnOrderReturns202WithALocationToPoll() throws Exception {
        Order pending = new Order("o-1", "Asha", List.of(new OrderItem("Idli", 2, new BigDecimal("1.50"))),
                new BigDecimal("3.00"), OrderStatus.PENDING, Instant.now(), List.of());
        when(orders.place(eq("Asha"), any())).thenReturn(pending);

        mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content("""
                        {"customerName": "Asha", "items": [{"name": "Idli", "quantity": 2, "price": 1.50}]}
                        """))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", "http://localhost/orders/o-1"))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void orderWithoutItemsIsABadRequest() throws Exception {
        mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content("""
                        {"customerName": "Asha", "items": []}
                        """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void unknownOrderIs404() throws Exception {
        mvc.perform(get("/orders/nope")).andExpect(status().isNotFound());
    }
}
