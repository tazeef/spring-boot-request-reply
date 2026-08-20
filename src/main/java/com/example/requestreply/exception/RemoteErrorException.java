package com.example.requestreply.exception;

/** Thrown (as the future's cause) when a replier forwards an error back to the requester. */
public class RemoteErrorException extends RequestReplyException {

    private final String correlationId;

    public RemoteErrorException(String correlationId, String remoteMessage) {
        super("Remote error for correlationId=" + correlationId + ": " + remoteMessage);
        this.correlationId = correlationId;
    }

    public String getCorrelationId() {
        return correlationId;
    }
}
