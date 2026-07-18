/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.benchmarks.LatencyAwareCoalescingBenchmark.Fixture;
import dev.hardwood.benchmarks.LatencyAwareCoalescingBenchmark.StorageProfile;
import dev.hardwood.benchmarks.LatencyAwareCoalescingBenchmark.ThresholdPolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LatencyAwareCoalescingBenchmarkTest {

    @Test
    void explainsHowToGenerateMissingFixture(@TempDir Path temporaryDirectory) {
        Path missingFixture = temporaryDirectory.resolve("missing.parquet");

        assertThatThrownBy(() -> LatencyAwareCoalescingBenchmark.readFixture(missingFixture))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(missingFixture.toString())
                .hasMessageContaining("python performance-testing/generate_latency_coalescing_data.py")
                .hasCauseInstanceOf(NoSuchFileException.class);
    }

    @Test
    void resolvesProfileThresholds() {
        assertThat(StorageProfile.CONTROL.thresholdBytes(ThresholdPolicy.ZERO)).isZero();
        assertThat(StorageProfile.CONTROL.thresholdBytes(ThresholdPolicy.BREAK_EVEN)).isZero();
        assertThat(StorageProfile.LOW_LATENCY_REMOTE.thresholdBytes(ThresholdPolicy.BREAK_EVEN))
                .isEqualTo(1_048_576);
        assertThat(StorageProfile.S3_LIKE.thresholdBytes(ThresholdPolicy.BREAK_EVEN))
                .isEqualTo(2_516_583);
        assertThat(StorageProfile.S3_LIKE.thresholdBytes(ThresholdPolicy.CURRENT))
                .isEqualTo(65_536);
    }

    @Test
    void acceptsFixtureGapIntervalBoundaries() {
        Fixture.GAP_32K.validateGaps(24L * 1024, 48L * 1024);
        Fixture.GAP_128K.validateGaps(96L * 1024, 160L * 1024);
        Fixture.GAP_2M.validateGaps(7L * 1024 * 1024 / 4, 9L * 1024 * 1024 / 4);
    }

    @Test
    void rejectsFixtureGapsOutsideIntervalWithDetails() {
        assertThatThrownBy(() -> Fixture.GAP_32K.validateGaps(100L * 1024, 110L * 1024))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("coalescing_gap_32k.parquet")
                .hasMessageContaining("102400")
                .hasMessageContaining("24576")
                .hasMessageContaining("49152");
    }
}
