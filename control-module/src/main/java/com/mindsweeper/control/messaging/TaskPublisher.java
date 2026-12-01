package com.mindsweeper.control.messaging;

import jakarta.jms.JMSException;

public interface TaskPublisher {

    void publish(IngestionTaskMessage task)
            throws JMSException;
}
