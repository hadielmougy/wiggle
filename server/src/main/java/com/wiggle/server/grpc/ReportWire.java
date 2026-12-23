package com.wiggle.server.grpc;

import com.google.protobuf.InvalidProtocolBufferException;
import com.wiggle.proto.ReportedRun;
import com.wiggle.server.engine.WorkflowEngine;

/** A reported run's wire form, as the command backlog stores it: the {@link ReportedRun} message's bytes. */
public final class ReportWire {

    private ReportWire() { }

    /** The run {@code bytes} encode, read exactly as {@code ReportSteps} reads it off the wire. */
    public static WorkflowEngine.Run decode(byte[] bytes) {
        ReportedRun r;
        try {
            r = ReportedRun.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("not a ReportedRun", e);
        }
        return new WorkflowEngine.Run(r.getTaskId(), r.getLeaseOwner(), GrpcApi.stepInputs(r), r.getFinal(),
                CriteriaWire.decode(r.getCriteriaList()));
    }
}
