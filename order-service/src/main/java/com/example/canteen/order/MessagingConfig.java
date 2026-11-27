package com.example.canteen.order;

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
import org.springframework.amqp.core.TopicExchange;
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
 * Everything order-service needs from RabbitMQ: names, queues, JSON and retry rules.
 *
 * <p>The same rules apply in every service of this project:
 * <ul>
 *   <li>There is one durable <b>topic exchange</b>, {@code canteen.events}. A publisher only knows this
 *       exchange and a routing key such as {@code order.placed}. It does not know who listens.</li>
 *   <li><b>The consumer owns its queue.</b> Each service declares the queues it reads from and binds them
 *       to the routing keys it cares about. Queue names follow {@code <service>.<event>}.</li>
 *   <li>Every queue has a <b>dead-letter queue</b> ({@code <queue>.dlq}). A message that keeps failing,
 *       or that is malformed, ends up there instead of blocking the queue or looping forever.</li>
 * </ul>
 * Every service declares the exchanges too. That is safe: declaring something that already exists with
 * the same settings does nothing.
 *
 * <p>Each service has its own copy of this class on purpose: the services share no code, so each one
 * can change and deploy on its own. A bigger system would move the common part into a small shared
 * library (the "microservice chassis" pattern).
 */
@Configuration
class MessagingConfig {

    /** The one exchange all business events go through. */
    static final String EXCHANGE = "canteen.events";
    /** Where RabbitMQ sends messages that a consumer rejected. */
    static final String DEAD_LETTER_EXCHANGE = "canteen.dlx";

    // Routing keys: "<who>.<what happened>". Published by order-service:
    static final String ORDER_PLACED = "order.placed";
    // ...and the ones order-service listens to:
    static final String PAYMENT_APPROVED = "payment.approved";
    static final String PAYMENT_DECLINED = "payment.declined";
    static final String ORDER_READY = "kitchen.order-ready";

    // Our own queues, one per event we consume.
    static final String PAYMENT_APPROVED_QUEUE = "order-service.payment-approved";
    static final String PAYMENT_DECLINED_QUEUE = "order-service.payment-declined";
    static final String ORDER_READY_QUEUE = "order-service.order-ready";

    // Mediator topology (README, section 3.1). A second exchange, canteen.mediator, of type DIRECT:
    // point-to-point channels whose routing key is the queue name. We send a mediated order's OrderPlaced
    // to the mediator's event queue (declared by order-mediator), and the mediator sends status changes
    // to our own channel.
    static final String MEDIATOR_EXCHANGE = "canteen.mediator";
    static final String MEDIATOR_EVENT_QUEUE = "order-mediator.order-placed";
    static final String ORDER_STATUS_QUEUE = "order-service.order-status";

    @Bean
    Declarables topology() {
        TopicExchange events = new TopicExchange(EXCHANGE); // durable, not auto-deleted
        DirectExchange mediator = new DirectExchange(MEDIATOR_EXCHANGE);
        DirectExchange deadLetters = new DirectExchange(DEAD_LETTER_EXCHANGE);

        List<Declarable> all = new ArrayList<>(List.of(events, mediator, deadLetters));
        all.addAll(queueWithDeadLetterQueue(PAYMENT_APPROVED_QUEUE, PAYMENT_APPROVED, events, deadLetters));
        all.addAll(queueWithDeadLetterQueue(PAYMENT_DECLINED_QUEUE, PAYMENT_DECLINED, events, deadLetters));
        all.addAll(queueWithDeadLetterQueue(ORDER_READY_QUEUE, ORDER_READY, events, deadLetters));
        all.addAll(channelWithDeadLetterQueue(ORDER_STATUS_QUEUE, mediator, deadLetters));
        return new Declarables(all);
    }

    /**
     * A durable queue bound to {@code routingKey}, plus its dead-letter queue.
     *
     * <p>When a consumer rejects a message (without requeue), RabbitMQ re-publishes it to
     * {@code canteen.dlx} with routing key {@code <queue>.dlq}. Only our own DLQ is bound to that key,
     * so the dead letter lands next to the queue it came from, not in some other service's DLQ.
     */
    static List<Declarable> queueWithDeadLetterQueue(String queueName, String routingKey,
                                                     TopicExchange events, DirectExchange deadLetters) {
        String dlqName = queueName + ".dlq";
        Queue queue = QueueBuilder.durable(queueName)
                .deadLetterExchange(DEAD_LETTER_EXCHANGE)
                .deadLetterRoutingKey(dlqName)
                .build();
        Queue dlq = QueueBuilder.durable(dlqName).build();
        return List.of(
                queue,
                dlq,
                BindingBuilder.bind(queue).to(events).with(routingKey),
                BindingBuilder.bind(dlq).to(deadLetters).with(dlqName));
    }

    /**
     * A point-to-point channel for the mediator topology: a durable queue bound to the direct exchange
     * {@code canteen.mediator} with its own name as the routing key, plus its dead-letter queue.
     * One routing key, one queue: whatever is sent there is processed once, by us.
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
     * Messages are plain JSON. Spring Boot uses this converter for RabbitTemplate and @RabbitListener.
     *
     * <p>By default Spring adds a {@code __TypeId__} header holding the sender's Java class name.
     * We switch that off: other services must not depend on our class names. On the receiving side
     * the converter uses the type of the {@code @RabbitListener} method parameter (the "inferred" type,
     * which is the default precedence). The contract between services is the exchange, the routing key
     * and the JSON fields, nothing else.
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

    /**
     * Retries (configured in application.yml) help with temporary problems. They cannot fix a broken
     * message, so these two exceptions skip the retries and go straight to the dead-letter queue:
     * <ul>
     *   <li>{@link MessageConversionException}: the body is not valid JSON for our event type.</li>
     *   <li>{@link AmqpRejectAndDontRequeueException}: our own validation said the event is unusable.</li>
     * </ul>
     */
    @Bean
    RabbitListenerRetrySettingsCustomizer doNotRetryMalformedMessages() {
        return retry -> retry.setExceptionExcludes(
                List.of(MessageConversionException.class, AmqpRejectAndDontRequeueException.class));
    }
}
