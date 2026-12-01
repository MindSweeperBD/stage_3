package com.mindsweeper.control;

import com.mindsweeper.control.config.ControlConfig;
import com.mindsweeper.control.discovery.*;
import com.mindsweeper.control.state.ConsulVersionedStore;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ControlFoundationTest {

    @Test
    void discoveryAndCasContract() throws Exception {

        var server = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        server.createContext(
                "/v1/health/service/search",
                e -> {

                    String body = """
                            [
                              {
                                "Node": {
                                  "Node": "n1",
                                  "Address": "10.0.0.1"
                                },
                                "Service": {
                                  "ID": "s1",
                                  "Address": "",
                                  "Port": 7003
                                }
                              }
                            ]
                            """;

                    byte[] b = body.getBytes(
                            StandardCharsets.UTF_8
                    );

                    e.sendResponseHeaders(200, b.length);
                    e.getResponseBody().write(b);
                    e.close();
                }
        );

        server.createContext(
                "/v1/kv/test/1",
                e -> {

                    if (e.getRequestMethod().equals("GET")) {

                        e.sendResponseHeaders(404, -1);

                    } else {

                        byte[] b = (
                                "cas=0".equals(
                                        e.getRequestURI().getQuery()
                                )
                                ? "true"
                                : "false"
                        ).getBytes(StandardCharsets.UTF_8);

                        e.sendResponseHeaders(200, b.length);
                        e.getResponseBody().write(b);
                    }

                    e.close();
                }
        );

        server.start();

        try {

            var config = ControlConfig.from(
                    Map.of(
                            "CONSUL_URL",
                            "http://127.0.0.1:"
                                    + server.getAddress().getPort()
                    )
            );

            var http = new ConsulHttp(config);

            var discovery = new ServiceDiscovery(http);

            assertEquals(
                    "http://10.0.0.1:7003",
                    discovery.ready("search")
                            .get(0)
                            .baseUri()
                            .toString()
            );

            var store = new ConsulVersionedStore(
                    http,
                    "test"
            );

            assertTrue(
                    store.read(1).isEmpty()
            );

            assertTrue(
                    store.compareAndSet(1, 0, "{}")
            );

            assertFalse(
                    store.compareAndSet(1, 99, "{}")
            );

        } finally {
            server.stop(0);
        }
    }
}
