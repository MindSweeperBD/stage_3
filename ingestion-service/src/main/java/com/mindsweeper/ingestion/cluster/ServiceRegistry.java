package com.mindsweeper.ingestion.cluster;

import java.io.IOException;

public interface ServiceRegistry extends AutoCloseable {

    void register() throws IOException, InterruptedException;

    void deregister();

    boolean isRegistered();

    @Override
    void close();
}
