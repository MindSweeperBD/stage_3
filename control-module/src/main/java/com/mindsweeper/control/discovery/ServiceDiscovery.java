package com.mindsweeper.control.discovery;

import com.google.gson.*;

import java.io.IOException;
import java.net.URI;
import java.util.*;

public final class ServiceDiscovery {

    public record Instance(
            String id,
            String node,
            String address,
            int port
    ) {

        public URI baseUri() {
            try {
                return new URI(
                        "http",
                        null,
                        address,
                        port,
                        null,
                        null,
                        null
                );
            } catch (Exception e) {
                throw new IllegalArgumentException(e);
            }
        }
    }

    private final ConsulHttp http;
    private final Gson gson = new Gson();

    public ServiceDiscovery(ConsulHttp http) {
        this.http = http;
    }

    public List<Instance> ready(String service)
        throws IOException, InterruptedException {

    return discover(service, true);
}

public List<Instance> registered(String service)
        throws IOException, InterruptedException {

    return discover(service, false);
}

private List<Instance> discover(
        String service,
        boolean passingOnly
) throws IOException, InterruptedException {

    String path = "/v1/health/service/"
            + ConsulHttp.segment(service)
            + "?consistent"
            + (passingOnly ? "&passing=true" : "");

    String body = ConsulHttp.requireOk(
            http.request("GET", path, null)
    );

    List<Instance> result = new ArrayList<>();

    for (JsonElement element :
            JsonParser.parseString(body).getAsJsonArray()) {

        JsonObject entry = element.getAsJsonObject();

        JsonObject s = entry.getAsJsonObject("Service");

        JsonObject n = entry.getAsJsonObject("Node");

        String address = s.get("Address").getAsString();

        if (address.isBlank()) {
            address = n.get("Address").getAsString();
        }

        result.add(new Instance(
                s.get("ID").getAsString(),
                n.get("Node").getAsString(),
                address,
                s.get("Port").getAsInt()
        ));
    }

    return List.copyOf(result);
}

    public void register(
            String service,
            String id,
            String address,
            int port
    ) throws IOException, InterruptedException {

        ConsulHttp.segment(service);
        ConsulHttp.segment(id);

        if (address.isBlank()
                || port < 1
                || port > 65535) {

            throw new IllegalArgumentException(
                    "Invalid advertised endpoint"
            );
        }

        String check =
                new Instance(id, "", address, port)
                        .baseUri() + "/ready";

        var payload = Map.of(
                "Name", service,
                "ID", id,
                "Address", address,
                "Port", port,
                "Check", Map.of(
                        "HTTP", check,
                        "Interval", "5s",
                        "Timeout", "2s",
                        "DeregisterCriticalServiceAfter", "2m"
                )
        );

        ConsulHttp.requireOk(
                http.request(
                        "PUT",
                        "/v1/agent/service/register",
                        gson.toJson(payload)
                )
        );
    }

    public void deregister(String id)
            throws IOException, InterruptedException {

        ConsulHttp.requireOk(
                http.request(
                        "PUT",
                        "/v1/agent/service/deregister/"
                                + ConsulHttp.segment(id),
                        null
                )
        );
    }
}
