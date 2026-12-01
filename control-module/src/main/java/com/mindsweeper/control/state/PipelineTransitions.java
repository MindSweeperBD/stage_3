package com.mindsweeper.control.state;

import com.mindsweeper.control.PipelineState;

public final class PipelineTransitions {

    private PipelineTransitions() {
    }

    public static boolean isAllowed(
            PipelineState current,
            PipelineState next
    ) {

        if (current == null || next == null) {
            return false;
        }

        if (current == next) {
            return false;
        }

        return switch (current) {

            case PENDING ->
                    next == PipelineState.INGESTING
                    || next == PipelineState.INGESTED
                    || next == PipelineState.FAILED;

            case INGESTING ->
                    next == PipelineState.INGESTED
                    || next == PipelineState.FAILED;

            case INGESTED ->
                    next == PipelineState.INDEXING
                    || next == PipelineState.INDEXED
                    || next == PipelineState.FAILED;

            case INDEXING ->
                    next == PipelineState.INDEXED
                    || next == PipelineState.FAILED;

            case INDEXED ->
                    next == PipelineState.VERIFIED
                    || next == PipelineState.FAILED;

            case VERIFIED, FAILED -> false;
        };
    }
}
