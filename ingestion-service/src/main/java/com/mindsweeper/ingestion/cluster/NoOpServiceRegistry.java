package com.mindsweeper.ingestion.cluster;

public class NoOpServiceRegistry implements ServiceRegistry {

    @Override
    public void register() {
    }

    @Override
    public void deregister() {
    }

    @Override
    public boolean isRegistered() {
        return false;
    }

    @Override
    public void close() {
    }
}
