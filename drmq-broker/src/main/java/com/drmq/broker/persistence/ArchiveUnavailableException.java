package com.drmq.broker.persistence;

/**
 * The tiered-storage archive could not be read (network error, timeout, permissions). This is different from the
 * archive simply not holding a segment: callers must not treat it as "no such data" and skip past it.
 */
public class ArchiveUnavailableException extends RuntimeException {
    public ArchiveUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
