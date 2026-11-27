package com.example.canteen.payment;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The real thing: payment-service against a real RabbitMQ started by Testcontainers.
 * Checks the wiring that unit tests cannot see: queue declarations, JSON conversion, the DLQ.
 * Skipped when Docker is not available.
 */
@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
class PaymentServiceIntegrationTest {

    @Container
    @ServiceConnection
    static RabbitMQContainer broker = new RabbitMQContainer("rabbitmq:4-management-alpine");

    /** A queue of our own that sees every payment event, like any other subscriber would. */
    static final String PAYMENT_EVENTS = "test.payment-events";

    @Autowired
    RabbitTemplate rabbit;

    @Autowired
    AmqpAdmin admin;

    @BeforeEach
    void subscribeToPaymentEvents() {
        Queue queue = new Queue(PAYMENT_EVENTS);
        admin.declareQueue(queue);
        admin.declareBinding(BindingBuilder.bind(queue).to(new TopicExchange("canteen.events")).with("payment.*"));
        admin.purgeQueue(PAYMENT_EVENTS, false);
    }

    /**
     * Stop our listeners before Testcontainers stops the broker (JUnit runs {@code @AfterAll} first).
     * Otherwise they try to reconnect to a broker that is gone and log a harmless but scary ERROR.
     */
    @AfterAll
    static void stopListenersBeforeTheBrokerStops(@Autowired RabbitListenerEndpointRegistry listeners) {
        listeners.stop();
    }

    @Test
    void orderPlacedLeadsToExactlyOnePaymentEvenWhenDeliveredTwice() {
        Message orderPlaced = json("""
                {"eventId": "it-1", "eventType": "OrderPlaced", "orderId": "o-1", "total": 12.50,
                 "customerName": "Asha", "items": []}
                """);

        rabbit.send("canteen.events", "order.placed", orderPlaced);
        rabbit.send("canteen.events", "order.placed", orderPlaced); // same eventId again

        Message payment = rabbit.receive(PAYMENT_EVENTS, 10_000);
        assertThat(payment).isNotNull();
        assertThat(payment.getMessageProperties().getReceivedRoutingKey()).isEqualTo("payment.approved");
        assertThat(body(payment)).contains("\"eventType\":\"PaymentApproved\"", "\"orderId\":\"o-1\"");
        assertThat(payment.getMessageProperties().getHeaders()).doesNotContainKey("__TypeId__");

        assertThat(rabbit.receive(PAYMENT_EVENTS, 2_000)).as("the duplicate must not be paid").isNull();
    }

    @Test
    void malformedMessagesEndUpInTheDeadLetterQueue() {
        rabbit.send("canteen.events", "order.placed", json("this is not json"));
        rabbit.send("canteen.events", "order.placed", json("""
                {"eventId": "it-2", "eventType": "OrderPlaced", "total": 5.00}
                """)); // no orderId

        String dlq = "payment-service.order-placed.dlq";
        assertThat(rabbit.receive(dlq, 10_000)).isNotNull();
        assertThat(rabbit.receive(dlq, 10_000)).isNotNull();
        assertThat(rabbit.receive(PAYMENT_EVENTS, 1_000)).isNull();
    }

    private static Message json(String body) {
        return MessageBuilder.withBody(body.getBytes(StandardCharsets.UTF_8))
                .setContentType("application/json")
                .build();
    }

    private static String body(Message message) {
        return new String(message.getBody(), StandardCharsets.UTF_8);
    }
}
