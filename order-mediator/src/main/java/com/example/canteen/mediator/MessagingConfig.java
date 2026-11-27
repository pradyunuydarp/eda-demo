package com.example.canteen.mediator;

import java.util.ArrayList;
import java.util.List;

import tools.jackson.databind.JavaType;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.connection.ConnectionNameStrategy;
import org.springframework.amqp.support.converter.DefaultJacksonJavaTypeMapper;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.rabbitmq.autoconfigure.RabbitListenerRetrySettingsCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Everything the event mediator needs from RabbitMQ: names, queues, JSON and retry rules.
 *
 * <p>The mediator topology has its own exchange, {@code canteen.mediator}. It is a <b>direct</b>
 * exchange: it delivers a message to the queue bound with exactly the message's routing key. Every queue
 * on it is bound with its own name as the routing key, so one routing key reaches exactly one queue.
 * Each queue is a <b>point-to-point channel</b> (the EDA lecture's "queue model"): the message is
 * processed once, by one consumer.
 *
 * <p>Why not the topic exchange {@code canteen.events}? There, every event is copied to every subscriber
 * (the lecture's "topic model"). The mediator does not broadcast; it addresses one processor at a time.
 * Why not RabbitMQ's default exchange, which also routes by queue name? It would work, but its bindings
 * are invisible. A named exchange shows the routing table in the UI (Exchanges -> canteen.mediator ->
 * Bindings), and {@code scripts/demo.sh} checks it.
 *
 * <p>The rules of the broker topology still hold: the consumer owns (declares) its queue, every queue has
 * a dead-letter queue, messages are JSON without {@code __TypeId__}, and failures are retried and then
 * dead-lettered.
 */
@Configuration
class MessagingConfig {

    /** The mediator topology's exchange: point-to-point channels, routing key = queue name. */
    static final String MEDIATOR_EXCHANGE = "canteen.mediator";
    /** Where RabbitMQ sends messages that a consumer rejected. Shared with the broker topology. */
    static final String DEAD_LETTER_EXCHANGE = "canteen.dlx";

    // Our own queues. The EVENT QUEUE receives the initial event (OrderPlaced) from order-service...
    static final String EVENT_QUEUE = "order-mediator.order-placed";
    // ...and the processors send the outcome of each step to these reply queues.
    static final String PAYMENT_RESULT_QUEUE = "order-mediator.payment-result";
    static final String ORDER_PREPARED_QUEUE = "order-mediator.order-prepared";

    // The EVENT CHANNELS we send to. Each one is declared by the processor that reads it, not by us.
    static final String CHARGE_PAYMENT_CHANNEL = "payment-service.charge-payment";
    static final String PREPARE_ORDER_CHANNEL = "kitchen-service.prepare-order";
    static final String ORDER_STATUS_CHANNEL = "order-service.order-status";

    // Return addresses ("exchange/routing key") that we put in the reply_to property of a request.
    // The processor replies there. It does not need to know who asked, or what comes next.
    static final String PAYMENT_RESULT_REPLY_TO = MEDIATOR_EXCHANGE + "/" + PAYMENT_RESULT_QUEUE;
    static final String ORDER_PREPARED_REPLY_TO = MEDIATOR_EXCHANGE + "/" + ORDER_PREPARED_QUEUE;

    @Bean
    Declarables topology() {
        DirectExchange mediator = new DirectExchange(MEDIATOR_EXCHANGE); // durable, not auto-deleted
        DirectExchange deadLetters = new DirectExchange(DEAD_LETTER_EXCHANGE);

        List<Declarable> all = new ArrayList<>(List.of(mediator, deadLetters));
        all.addAll(channelWithDeadLetterQueue(EVENT_QUEUE, mediator, deadLetters));
        all.addAll(channelWithDeadLetterQueue(PAYMENT_RESULT_QUEUE, mediator, deadLetters));
        all.addAll(channelWithDeadLetterQueue(ORDER_PREPARED_QUEUE, mediator, deadLetters));
        return new Declarables(all);
    }

    /**
     * A point-to-point channel: a durable queue bound to {@code canteen.mediator} with its own name as the
     * routing key, plus its dead-letter queue (same scheme as in the broker topology).
     */
    static List<Declarable> channelWithDeadLetterQueue(String queueName, DirectExchange mediator,
                                                       DirectExchange deadLetters) {
        String dlqName = queueName + ".dlq";
        Queue queue = QueueBuilder.durable(queueName)
                .deadLetterExchange(DEAD_LETTER_EXCHANGE)
                .deadLetterRoutingKey(dlqName)
                .build();
        Queue dlq = QueueBuilder.durable(dlqName).build();
        return List.of(
                queue,
                dlq,
                BindingBuilder.bind(queue).to(mediator).with(queueName),
                BindingBuilder.bind(dlq).to(deadLetters).with(dlqName));
    }

    /**
     * Messages are plain JSON, without the {@code __TypeId__} header (see order-service's MessagingConfig
     * for the reasoning). The listener's parameter type decides how the JSON is read.
     */
    @Bean
    MessageConverter jsonMessageConverter() {
        JacksonJsonMessageConverter converter = new JacksonJsonMessageConverter();
        converter.setJavaTypeMapper(new DefaultJacksonJavaTypeMapper() {
            @Override
            public void fromJavaType(JavaType javaType, MessageProperties properties) {
                // Intentionally empty: write no __TypeId__ header.
            }
        });
        return converter;
    }

    /** Names our connection after the service, so you can tell them apart in the RabbitMQ UI (Connections). */
    @Bean
    ConnectionNameStrategy connectionName(@Value("${spring.application.name}") String serviceName) {
        return connectionFactory -> serviceName;
    }

    /** Broken messages skip the retries and go straight to the dead-letter queue (as in every service). */
    @Bean
    RabbitListenerRetrySettingsCustomizer doNotRetryMalformedMessages() {
        return retry -> retry.setExceptionExcludes(
                List.of(MessageConversionException.class, AmqpRejectAndDontRequeueException.class));
    }
}
