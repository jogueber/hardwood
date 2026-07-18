/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks.io;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

import dev.hardwood.InputFile;

public final class LatencyInputFile implements InputFile {

    private final InputFile delegate;
    private final long requestLatencyNanos;
    private final long bandwidthBytesPerSecond;
    private final ReentrantLock diagnosticsGate;
    private final AtomicLong requestCount = new AtomicLong();
    private final AtomicLong completedReadCount = new AtomicLong();
    private final AtomicLong requestedBytes = new AtomicLong();
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicInteger maxConcurrentReads = new AtomicInteger();

    public LatencyInputFile(InputFile delegate, long requestLatencyNanos, long bandwidthBytesPerSecond) {
        this(delegate, requestLatencyNanos, bandwidthBytesPerSecond, new ReentrantLock());
    }

    LatencyInputFile(
            InputFile delegate, long requestLatencyNanos, long bandwidthBytesPerSecond, ReentrantLock diagnosticsGate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.diagnosticsGate = Objects.requireNonNull(diagnosticsGate, "diagnostics gate must not be null");
        if (requestLatencyNanos < 0) {
            throw new IllegalArgumentException("request latency must not be negative");
        }
        if (bandwidthBytesPerSecond <= 0 && (requestLatencyNanos != 0 || bandwidthBytesPerSecond != 0)) {
            throw new IllegalArgumentException("bandwidth must be positive unless latency and bandwidth are zero");
        }
        this.requestLatencyNanos = requestLatencyNanos;
        this.bandwidthBytesPerSecond = bandwidthBytesPerSecond;
    }

    long delayNanos(int length) {
        if (requestLatencyNanos == 0 && bandwidthBytesPerSecond == 0) {
            return 0;
        }
        long scaledLength = Math.multiplyExact((long) length, 1_000_000_000L);
        long transferNanos = Math.ceilDiv(scaledLength, bandwidthBytesPerSecond);
        return Math.addExact(requestLatencyNanos, transferNanos);
    }

    public void resetDiagnostics() {
        diagnosticsGate.lock();
        try {
            if (inFlight.get() != 0) {
                throw new IllegalStateException("cannot reset diagnostics while reads are in flight");
            }
            requestCount.set(0);
            completedReadCount.set(0);
            requestedBytes.set(0);
            maxConcurrentReads.set(0);
        }
        finally {
            diagnosticsGate.unlock();
        }
    }

    public long requestCount() {
        return requestCount.get();
    }

    public long completedReadCount() {
        return completedReadCount.get();
    }

    public long requestedBytes() {
        return requestedBytes.get();
    }

    public int maxConcurrentReads() {
        return maxConcurrentReads.get();
    }

    @Override
    public void open() throws IOException {
        delegate.open();
    }

    @Override
    public ByteBuffer readRange(long offset, int length) throws IOException {
        diagnosticsGate.lock();
        try {
            requestCount.incrementAndGet();
            requestedBytes.addAndGet(length);
            int concurrent = inFlight.incrementAndGet();
            maxConcurrentReads.accumulateAndGet(concurrent, Math::max);
        }
        finally {
            diagnosticsGate.unlock();
        }
        try {
            park(delayNanos(length));
            ByteBuffer result = delegate.readRange(offset, length);
            completedReadCount.incrementAndGet();
            return result;
        }
        finally {
            inFlight.decrementAndGet();
        }
    }

    @Override
    public long length() throws IOException {
        return delegate.length();
    }

    @Override
    public String name() {
        return delegate.name();
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    private static void park(long delayNanos) throws InterruptedIOException {
        long start = System.nanoTime();
        long elapsed = 0;
        while (elapsed < delayNanos) {
            LockSupport.parkNanos(delayNanos - elapsed);
            if (Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while simulating input latency");
            }
            elapsed = System.nanoTime() - start;
        }
    }
}
