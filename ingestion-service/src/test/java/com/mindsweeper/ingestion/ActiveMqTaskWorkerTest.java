package com.mindsweeper.ingestion;

import com.google.gson.Gson;
import com.mindsweeper.ingestion.cluster.HttpPeerClient;
import com.mindsweeper.ingestion.messaging.ActiveMqConfig;
import com.mindsweeper.ingestion.messaging.ActiveMqTaskWorker;
import com.mindsweeper.ingestion.messaging.PipelineEventMessage;
import com.mindsweeper.ingestion.storage.IngestionStore;
import com.mindsweeper.ingestion.worker.TaskRecord;
import com.mindsweeper.ingestion.worker.TaskRegistry;
import com.mindsweeper.ingestion.worker.TaskState;
import com.mindsweeper.ingestion.worker.WorkerContext;
import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ActiveMqTaskWorkerTest {

    private static final Gson JSON = new Gson();

    @TempDir
    Path temp;

    @Test
    void processesQueueRetriesOnFailureAndTogglesWithRoleChanges()
            throws Exception {

        String brokerUrl = "vm://test-broker-" + UUID.randomUUID()
                + "?broker.persistent=false&broker.useJmx=false";

        IngestionStore store = new IngestionStore(temp);

        AtomicInteger attempts = new AtomicInteger(0);

        BookDownloader flakyDownloader = new BookDownloader() {
            @Override
            public Book download(int id) throws IOException {
                int currentAttempt = attempts.incrementAndGet();
                if (currentAttempt == 1) {
                    throw new IOException("Simulated transient failure");
                }
                return new Book(
                        "Title: Resilient Book",
                        "Body content recovered after ActiveMQ retry."
                );
            }
        };

        WorkerContext workerContext = new WorkerContext(
                "worker-jms-1",
                "node-lab-1",
                "ingestion",
                true
        );

        TaskRegistry taskRegistry = new TaskRegistry(workerContext);

        IngestionCoordinator coordinator = new IngestionCoordinator(
                store,
                flakyDownloader,
                workerContext,
                taskRegistry,
                new HttpPeerClient(List.of())
        );

        ActiveMqConfig config = new ActiveMqConfig(
                brokerUrl,
                "ingestion.tasks",
                "indexing.tasks",
                "pipeline.events",
                3,
                100L,
                "http://node-lab-1:7001",
                true
        );

        try (ActiveMqTaskWorker jmsWorker = new ActiveMqTaskWorker(
                config,
                coordinator
        )) {
            jmsWorker.start();

            assertTrue(jmsWorker.isConnected());
            assertTrue(jmsWorker.isConsuming());

            workerContext.updateRole("search", true);
            assertFalse(jmsWorker.isConsuming());

            workerContext.updateRole("ingestion", true);
            assertTrue(jmsWorker.isConsuming());

            String taskId = jmsWorker.enqueueIngestionTask(1342);
            assertNotNull(taskId);

            long deadline = System.currentTimeMillis() + 8000L;
            while (!store.isComplete(1342)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }

            assertTrue(store.isComplete(1342));
            assertTrue(store.verify(1342).valid());
            assertTrue(attempts.get() >= 2);

            TaskRecord finalRecord = taskRegistry.findByTaskId(taskId)
                    .orElseThrow();
            assertEquals(TaskState.COMPLETED, finalRecord.state());
            assertTrue(finalRecord.attempt() >= 2);

            ActiveMQConnectionFactory checkFactory =
                    new ActiveMQConnectionFactory(brokerUrl);

            try (Connection conn = checkFactory.createConnection()) {
                conn.start();
                try (Session session = conn.createSession(
                        false,
                        Session.AUTO_ACKNOWLEDGE
                )) {
                    MessageConsumer indexingConsumer = session.createConsumer(
                            session.createQueue("indexing.tasks")
                    );
                    Message indexingMsg = indexingConsumer.receive(3000L);
                    assertNotNull(indexingMsg);
                    assertTrue(indexingMsg instanceof TextMessage);

                    PipelineEventMessage event = JSON.fromJson(
                            ((TextMessage) indexingMsg).getText(),
                            PipelineEventMessage.class
                    );

                    assertEquals(1342, event.bookId());
                    assertEquals("INGESTED", event.status());
                    assertEquals("worker-jms-1", event.workerId());
                    assertEquals(
                            "http://node-lab-1:7001/ingest/books/1342/bundle",
                            event.bundleUrl()
                    );
                    assertNotNull(event.bodySha256());
                }
            }
        }
    }
}
