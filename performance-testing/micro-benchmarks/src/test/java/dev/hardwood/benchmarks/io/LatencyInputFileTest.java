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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import dev.hardwood.InputFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.catchThrowable;

class LatencyInputFileTest {

    @Test
    void calculatesCeilingTransferDelay() {
        LatencyInputFile file = new LatencyInputFile(new StubInputFile(), 5_000_000L, 200_000_000L);

        assertThat(file.delayNanos(1)).isEqualTo(5_000_005L);
        assertThat(file.delayNanos(200_000_000)).isEqualTo(1_005_000_000L);
    }

    @Test
    void zeroLatencyControlHasNoTransferDelay() {
        LatencyInputFile file = new LatencyInputFile(new StubInputFile(), 0, 0);

        assertThat(file.delayNanos(Integer.MAX_VALUE)).isZero();
    }

    @Test
    void rejectsInvalidConfiguration() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new LatencyInputFile(new StubInputFile(), -1, 1));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new LatencyInputFile(new StubInputFile(), 1, 0));
        assertThatNullPointerException()
                .isThrownBy(() -> new LatencyInputFile(null, 0, 0));
    }

    @Test
    void delegatesLifecycleAndTracksSuccessfulReads() throws Exception {
        StubInputFile delegate = new StubInputFile();
        LatencyInputFile file = new LatencyInputFile(delegate, 0, 0);

        file.open();
        ByteBuffer result = file.readRange(4, 3);

        assertThat(delegate.opened).isTrue();
        assertThat(delegate.lastOffset).isEqualTo(4);
        assertThat(delegate.lastLength).isEqualTo(3);
        assertThat(result.remaining()).isEqualTo(3);
        assertThat(file.length()).isEqualTo(17);
        assertThat(file.name()).isEqualTo("stub");
        assertThat(file.requestCount()).isEqualTo(1);
        assertThat(file.completedReadCount()).isEqualTo(1);
        assertThat(file.requestedBytes()).isEqualTo(3);
        assertThat(file.maxConcurrentReads()).isEqualTo(1);

        file.resetDiagnostics();

        assertThat(file.requestCount()).isZero();
        assertThat(file.completedReadCount()).isZero();
        assertThat(file.requestedBytes()).isZero();
        assertThat(file.maxConcurrentReads()).isZero();

        file.close();
        assertThat(delegate.closed).isTrue();
    }

    @Test
    void preservesDelegateExceptionAndRestoresInFlightState() throws Exception {
        IOException sentinel = new IOException("sentinel");
        StubInputFile delegate = new StubInputFile();
        delegate.failure = sentinel;
        LatencyInputFile file = new LatencyInputFile(delegate, 0, 0);

        Throwable thrown = catchThrowable(() -> file.readRange(0, 5));

        assertThat(thrown).isSameAs(sentinel);
        assertThat(file.requestCount()).isEqualTo(1);
        assertThat(file.completedReadCount()).isZero();
        assertThat(file.requestedBytes()).isEqualTo(5);
        assertThat(file.maxConcurrentReads()).isEqualTo(1);

        file.resetDiagnostics();
        assertThat(file.requestCount()).isZero();
    }

    @Test
    void rejectsDiagnosticResetWhileReadIsInFlight() throws Exception {
        StubInputFile delegate = new StubInputFile();
        delegate.blockReads = true;
        LatencyInputFile file = new LatencyInputFile(delegate, 0, 0);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread reader = Thread.ofVirtual().start(() -> {
            try {
                file.readRange(0, 1);
            }
            catch (Throwable t) {
                failure.set(t);
            }
        });
        delegate.readStarted.await();

        assertThatIllegalStateException().isThrownBy(file::resetDiagnostics);

        delegate.allowRead.countDown();
        reader.join();
        assertThat(failure).hasValue(null);
        file.resetDiagnostics();
    }

    @Test
    void preservesInterruptionWhileDelayingRead() {
        LatencyInputFile file = new LatencyInputFile(new StubInputFile(), 100_000_000L, 1_000_000_000L);
        Thread.currentThread().interrupt();
        try {
            assertThat(catchThrowable(() -> file.readRange(0, 1)))
                    .isInstanceOf(InterruptedIOException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(file.requestCount()).isEqualTo(1);
            assertThat(file.completedReadCount()).isZero();
        }
        finally {
            Thread.interrupted();
        }
    }

    @Test
    void tracksIndependentConcurrentReadDelays() throws Exception {
        LatencyInputFile file = new LatencyInputFile(new StubInputFile(), 100_000_000L, 1_000_000_000L);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Runnable read = () -> {
            try {
                file.readRange(0, 1);
            }
            catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        };

        Thread first = Thread.ofVirtual().start(read);
        Thread second = Thread.ofVirtual().start(read);
        while (file.requestCount() != 2) {
            Thread.onSpinWait();
        }
        first.join();
        second.join();

        assertThat(failure).hasValue(null);
        assertThat(file.maxConcurrentReads()).isEqualTo(2);
        assertThat(file.completedReadCount()).isEqualTo(2);
    }

    private static final class StubInputFile implements InputFile {
        private final CountDownLatch readStarted = new CountDownLatch(1);
        private final CountDownLatch allowRead = new CountDownLatch(1);
        private boolean opened;
        private boolean closed;
        private boolean blockReads;
        private long lastOffset = -1;
        private int lastLength = -1;
        private IOException failure;

        @Override
        public void open() {
            opened = true;
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            lastOffset = offset;
            lastLength = length;
            readStarted.countDown();
            if (blockReads) {
                try {
                    allowRead.await();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            if (failure != null) {
                throw failure;
            }
            return ByteBuffer.allocate(length);
        }

        @Override
        public long length() {
            return 17;
        }

        @Override
        public String name() {
            return "stub";
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
