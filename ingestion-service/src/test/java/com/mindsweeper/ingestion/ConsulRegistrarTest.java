package com.mindsweeper.ingestion;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mindsweeper.ingestion.cluster.ConsulConfig;
import com.mindsweeper.ingestion.cluster.ConsulRegistrar;
import com.mindsweeper.ingestion.messaging.ActiveMqConfig;
import com.mindsweeper.ingestion.worker.WorkerContext;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ConsulRegistrarTest {

    @Test
    void registersAndDeregistersWithConsulUsingReadyCheckAndToken()
            throws Exception {

        AtomicReference<String> registerBody = new AtomicReference<>();
        AtomicReference<String> registerToken = new AtomicReference<>();
        AtomicReference<String> deregisterPath = new AtomicReference<>();
        AtomicReference<String> deregisterToken = new AtomicReference<>();

        HttpServer fakeConsul = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        fakeConsul.createContext("/v1/agent/service/register", exchange -> {
            registerToken.set(exchange.getRequestHeaders().getFirst("X-Consul-Token"));
            byte[] payload = exchange.getRequestBody().readAllBytes();
            registerBody.set(new String(payload, StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });

        fakeConsul.createContext("/v1/agent/service/deregister/", exchange -> {
            deregisterToken.set(exchange.getRequestHeaders().getFirst("X-Consul-Token"));
            deregisterPath.set(exchange.getRequestURI().getPath());
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });

        fakeConsul.start();

        try {
            String consulAddr = "http://127.0.0.1:"
                    + fakeConsul.getAddress().getPort();

            WorkerContext worker = new WorkerContext(
                    "worker-node1-7001",
                    "node-1",
                    "ingestion",
                    true
            );

            ConsulConfig config = ConsulConfig.from(
                    Map.of(
                            "CONSUL_ENABLED", "true",
                            "CONSUL_HTTP_ADDR", consulAddr,
                            "CONSUL_HTTP_TOKEN", "secret-token",
                            "INGESTION_ADVERTISE_HOST", "192.168.1.10"
                    ),
                    worker,
                    7001
            );

            ConsulRegistrar registrar = new ConsulRegistrar(config);

            assertFalse(registrar.isRegistered());
            registrar.register();
            assertTrue(registrar.isRegistered());

            assertEquals("secret-token", registerToken.get());
            assertNotNull(registerBody.get());

            JsonObject body = JsonParser.parseString(registerBody.get())
                    .getAsJsonObject();
            assertEquals("worker-node1-7001", body.get("ID").getAsString());
            assertEquals("ingestion", body.get("Name").getAsString());
            assertEquals("192.168.1.10", body.get("Address").getAsString());
            assertEquals(7001, body.get("Port").getAsInt());

            JsonObject check = body.getAsJsonObject("Check");
            assertEquals(
                    "http://192.168.1.10:7001/ready",
                    check.get("HTTP").getAsString()
            );

            registrar.close();

            assertFalse(registrar.isRegistered());
            assertEquals(
                    "/v1/agent/service/deregister/worker-node1-7001",
                    deregisterPath.get()
            );
            assertEquals("secret-token", deregisterToken.get());
        } finally {
            fakeConsul.stop(0);
        }
    }

    @Test
    void resolvesConsulUrlAndFallbackConsulHttpAddrAndAdvertiseHost() {

        WorkerContext worker = new WorkerContext(
                "worker-1",
                "node-1",
                "ingestion",
                true
        );

        ConsulConfig fromConsulUrl = ConsulConfig.from(
                Map.of(
                        "CONSUL_URL", "http://10.0.0.5:8500/",
                        "CONSUL_HTTP_ADDR", "http://10.0.0.9:8500"
                ),
                worker,
                7001
        );
        assertEquals("http://10.0.0.5:8500", fromConsulUrl.baseUrl());

        ConsulConfig fromConsulHttpAddr = ConsulConfig.from(
                Map.of("CONSUL_HTTP_ADDR", "10.0.0.9:8500/"),
                worker,
                7001
        );
        assertEquals("http://10.0.0.9:8500", fromConsulHttpAddr.baseUrl());

        ActiveMqConfig mqWithAdvertise = ActiveMqConfig.from(
                Map.of("INGESTION_ADVERTISE_HOST", "192.168.1.25"),
                worker,
                7001
        );
        assertEquals(
                "http://192.168.1.25:7001",
                mqWithAdvertise.publicBaseUrl()
        );

        ActiveMqConfig mqWithExplicitPublic = ActiveMqConfig.from(
                Map.of(
                        "INGESTION_ADVERTISE_HOST", "192.168.1.25",
                        "INGESTION_PUBLIC_URL", "http://custom-host:7001/"
                ),
                worker,
                7001
        );
        assertEquals(
                "http://custom-host:7001",
                mqWithExplicitPublic.publicBaseUrl()
        );
    }
}
