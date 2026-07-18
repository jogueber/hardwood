/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import dev.hardwood.InputFile;
import dev.hardwood.benchmarks.io.LatencyInputFile;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgs = { "-Xms1g", "-Xmx1g", "--add-modules", "jdk.incubator.vector" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class LatencyAwareCoalescingBenchmark {

    @Param({ "CONTROL", "LOW_LATENCY_REMOTE", "S3_LIKE" })
    private String profile;

    @Param({ "ZERO", "CURRENT", "BREAK_EVEN" })
    private String thresholdPolicy;

    @Param({ "GAP_32K", "GAP_128K", "GAP_2M" })
    private String fixture;

    private ByteBuffer fixtureBytes;
    private StorageProfile selectedProfile;
    private ParquetFileReader reader;
    private LatencyInputFile latencyInput;

    @Setup(Level.Trial)
    public void setupTrial() throws IOException {
        selectedProfile = StorageProfile.valueOf(profile);
        ThresholdPolicy selectedThresholdPolicy = ThresholdPolicy.valueOf(thresholdPolicy);
        Fixture selectedFixture = Fixture.valueOf(fixture);
        System.setProperty("hardwood.internal.maxCrossColumnGapBytes",
                Integer.toString(selectedProfile.thresholdBytes(selectedThresholdPolicy)));

        fixtureBytes = ByteBuffer.wrap(readFixture(selectedFixture.path())).asReadOnlyBuffer();
        try (ParquetFileReader validationReader = ParquetFileReader.open(InputFile.of(fixtureBytes.duplicate()))) {
            validateFixtureShape(selectedFixture, validationReader);
        }
    }

    static byte[] readFixture(Path path) throws IOException {
        try {
            return Files.readAllBytes(path);
        } catch (NoSuchFileException e) {
            throw new IOException("Missing benchmark fixture " + path
                    + "; generate it with: python performance-testing/generate_latency_coalescing_data.py", e);
        }
    }

    private static void validateFixtureShape(Fixture selectedFixture, ParquetFileReader validationReader) {
        List<RowGroup> rowGroups = validationReader.getFileMetaData().rowGroups();
        if (rowGroups.size() != 1) {
            throw new IllegalStateException("Fixture " + selectedFixture.fileName
                    + " has " + rowGroups.size() + " row groups; expected 1");
        }
        RowGroup rowGroup = rowGroups.getFirst();
        List<ColumnChunk> columns = rowGroup.columns();
        if (rowGroup.numRows() != 1 || columns.size() != 5) {
            throw new IllegalStateException("Fixture " + selectedFixture.fileName
                    + " has " + rowGroup.numRows() + " rows and " + columns.size()
                    + " column chunks; expected 1 row and 5 column chunks");
        }

        ColumnChunk p0 = columns.get(0);
        ColumnChunk p1 = columns.get(2);
        ColumnChunk p2 = columns.get(4);
        long firstGap = Math.subtractExact(
                p1.chunkStartOffset(),
                Math.addExact(p0.chunkStartOffset(), p0.metaData().totalCompressedSize()));
        long secondGap = Math.subtractExact(
                p2.chunkStartOffset(),
                Math.addExact(p1.chunkStartOffset(), p1.metaData().totalCompressedSize()));
        selectedFixture.validateGaps(firstGap, secondGap);
    }

    @Setup(Level.Invocation)
    public void setupInvocation() throws IOException {
        LatencyInputFile input = new LatencyInputFile(
                InputFile.of(fixtureBytes.duplicate()),
                selectedProfile.latencyNanos(),
                selectedProfile.bandwidthBytesPerSecond());
        reader = ParquetFileReader.open(input);
        input.resetDiagnostics();
        latencyInput = input;
    }

    @TearDown(Level.Invocation)
    public void tearDownInvocation() throws IOException {
        if (reader != null) {
            reader.close();
        }
    }

    @Benchmark
    public long readProjectedRows(IoCounters counters) {
        long checksum = 0;
        try (RowReader rows = reader.buildRowReader()
                .projection(ColumnProjection.columns("p0", "p1", "p2"))
                .build()) {
            while (rows.hasNext()) {
                rows.next();
                checksum = Math.addExact(checksum, rows.getLong(0));
                checksum = Math.addExact(checksum, rows.getLong(1));
                checksum = Math.addExact(checksum, rows.getLong(2));
            }
        }
        counters.requests = latencyInput.requestCount();
        counters.completedReads = latencyInput.completedReadCount();
        counters.requestedBytes = latencyInput.requestedBytes();
        counters.maxConcurrentReads = latencyInput.maxConcurrentReads();
        if (checksum != 66) {
            throw new IllegalStateException("Unexpected projected-row checksum: " + checksum);
        }
        return checksum;
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class IoCounters {
        public long requests;
        public long completedReads;
        public long requestedBytes;
        public long maxConcurrentReads;

        @Setup(Level.Invocation)
        public void reset() {
            requests = 0;
            completedReads = 0;
            requestedBytes = 0;
            maxConcurrentReads = 0;
        }
    }

    enum StorageProfile {
        CONTROL(0, 0),
        LOW_LATENCY_REMOTE(TimeUnit.MILLISECONDS.toNanos(5), 200L * 1024 * 1024),
        S3_LIKE(TimeUnit.MILLISECONDS.toNanos(30), 80L * 1024 * 1024);

        private final long latencyNanos;
        private final long bandwidthBytesPerSecond;

        StorageProfile(long latencyNanos, long bandwidthBytesPerSecond) {
            this.latencyNanos = latencyNanos;
            this.bandwidthBytesPerSecond = bandwidthBytesPerSecond;
        }

        long latencyNanos() {
            return latencyNanos;
        }

        long bandwidthBytesPerSecond() {
            return bandwidthBytesPerSecond;
        }

        int thresholdBytes(ThresholdPolicy policy) {
            return switch (policy) {
                case ZERO -> 0;
                case CURRENT -> 64 * 1024;
                case BREAK_EVEN -> latencyNanos == 0
                        ? 0
                        : Math.toIntExact(Math.ceilDiv(
                                Math.multiplyExact(latencyNanos, bandwidthBytesPerSecond),
                                1_000_000_000L));
            };
        }
    }

    enum ThresholdPolicy {
        ZERO,
        CURRENT,
        BREAK_EVEN
    }

    enum Fixture {
        GAP_32K("coalescing_gap_32k.parquet", 24L * 1024, 48L * 1024),
        GAP_128K("coalescing_gap_128k.parquet", 96L * 1024, 160L * 1024),
        GAP_2M("coalescing_gap_2m.parquet", 7L * 1024 * 1024 / 4, 9L * 1024 * 1024 / 4);

        private final String fileName;
        private final long minGap;
        private final long maxGap;

        Fixture(String fileName, long minGap, long maxGap) {
            this.fileName = fileName;
            this.minGap = minGap;
            this.maxGap = maxGap;
        }

        Path path() {
            return Path.of(BenchmarkData.dir()).resolve(fileName);
        }

        void validateGaps(long firstGap, long secondGap) {
            validateGap(firstGap);
            validateGap(secondGap);
        }

        private void validateGap(long gap) {
            if (gap < minGap || gap > maxGap) {
                throw new IllegalStateException("Fixture " + fileName
                        + " has gap " + gap + "; expected [" + minGap + ", " + maxGap + "]");
            }
        }
    }
}
