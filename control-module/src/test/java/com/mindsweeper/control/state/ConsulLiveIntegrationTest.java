package com.mindsweeper.control.state;

import com.mindsweeper.control.config.ControlConfig;
import com.mindsweeper.control.discovery.ConsulHttp;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(
        named = "RUN_CONSUL_INTEGRATION",
        matches = "true"
)
class ConsulLiveIntegrationTest {

    @Test
    void coordinatesConcurrentClaimsUsingRealConsul()
            throws Exception {

        var config = ControlConfig.fromEnvironment();

        var http = new ConsulHttp(config);

        String prefix = "mindsweeper/tests/"
                + UUID.randomUUID();

        var firstRepository =
                new ConsulStateRepository(
                        new ConsulVersionedStore(
                                http,
                                prefix
                        )
                );

        var secondRepository =
                new ConsulStateRepository(
                        new ConsulVersionedStore(
                                new ConsulHttp(config),
                                prefix
                        )
                );

        var executor = Executors.newFixedThreadPool(2);

        var start = new CountDownLatch(1);

        try {

            var first = executor.submit(() -> {

                start.await();

                return firstRepository.claim(
                        123,
                        "coordinator-a"
                ).isPresent();
            });

            var second = executor.submit(() -> {

                start.await();

                return secondRepository.claim(
                        123,
                        "coordinator-b"
                ).isPresent();
            });

            start.countDown();

            boolean a = first.get(
                    30,
                    TimeUnit.SECONDS
            );

            boolean b = second.get(
                    30,
                    TimeUnit.SECONDS
            );

            assertTrue(a ^ b);

            assertEquals(
                    firstRepository.get(123),
                    secondRepository.get(123)
            );

            assertEquals(
                    java.util.List.of(123),
                    firstRepository.listBookIds()
            );

        } finally {

            executor.shutdownNow();

            ConsulHttp.requireOk(
                    http.request(
                            "DELETE",
                            "/v1/kv/" + prefix + "?recurse",
                            null
                    )
            );
        }
    }
}
