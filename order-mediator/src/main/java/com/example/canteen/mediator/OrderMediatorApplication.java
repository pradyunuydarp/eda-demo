package com.example.canteen.mediator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class OrderMediatorApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderMediatorApplication.class, args);
    }

    /** The workflow rules and state. A plain Java class; this makes it a Spring bean for OrderMediator. */
    @Bean
    OrderWorkflows orderWorkflows() {
        return new OrderWorkflows();
    }
}
