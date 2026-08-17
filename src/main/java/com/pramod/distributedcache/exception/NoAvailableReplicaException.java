package com.pramod.distributedcache.exception;

public class NoAvailableReplicaException extends RuntimeException {
    public NoAvailableReplicaException(String message) {
        super(message);
    }
}
