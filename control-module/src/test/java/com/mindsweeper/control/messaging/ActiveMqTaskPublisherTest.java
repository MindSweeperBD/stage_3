package com.mindsweeper.control.messaging;

import com.google.gson.Gson;

import jakarta.jms.Session;
import jakarta.jms.TextMessage;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ActiveMqTaskPublisherTest {

    @Test
    void publishesCompatibleIngestionTask()
            throws Exception {

        BrokerService broker = new BrokerService();

        broker.setBrokerName("control-test");
        broker.setPersistent(false);
        broker.setUseJmx(false);

        broker.start();

        try {

            broker.waitUntilStarted();

            String url =
                    "vm://control-test?create=false";

            var config = new MessagingConfig(
                    url,
                    "ingestion.tasks",
                    "pipeline.events",
                    3,
                    500
            );

            var factory =
                    new ActiveMQConnectionFactory(url);

            var publisher = new ActiveMqTaskPublisher(
                    config,
                    factory
            );

            var task = new IngestionTaskMessage(
                    "test-task-123",
                    123,
                    1,
                    System.currentTimeMillis()
            );

            try (
                    var connection =
                            factory.createConnection();

                    var session =
                            connection.createSession(
                                    false,
                                    Session.AUTO_ACKNOWLEDGE
                            )
            ) {

                var queue = session.createQueue(
                        config.ingestionQueue()
                );

                try (
                        var consumer =
                                session.createConsumer(queue)
                ) {

                    connection.start();

                    publisher.publish(task);

                    var message = consumer.receive(5000);

                    assertNotNull(message);

                    assertInstanceOf(
                            TextMessage.class,
                            message
                    );

                    var text = (TextMessage) message;

                    var received = new Gson().fromJson(
                            text.getText(),
                            IngestionTaskMessage.class
                    );

                    assertEquals(task, received);

                    assertEquals(
                            task.taskId(),
                            text.getJMSCorrelationID()
                    );
                }
            }

        } finally {

            broker.stop();
            broker.waitUntilStopped();
        }
    }
}
