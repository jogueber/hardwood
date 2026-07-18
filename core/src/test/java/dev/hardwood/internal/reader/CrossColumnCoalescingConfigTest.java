/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class CrossColumnCoalescingConfigTest {

    private static final String PROPERTY =
            "hardwood.internal.maxCrossColumnGapBytes";

    @AfterEach
    void clearProperty() {
        System.clearProperty(PROPERTY);
    }

    @Test
    void defaultsTo64KiB() {
        assertThat(CrossColumnCoalescingConfig.readMaxGapBytes())
                .isEqualTo(64 * 1024);
    }

    @Test
    void readsNonNegativeOverride() {
        System.setProperty(PROPERTY, "0");
        assertThat(CrossColumnCoalescingConfig.readMaxGapBytes()).isZero();
        System.setProperty(PROPERTY, "2516582");
        assertThat(CrossColumnCoalescingConfig.readMaxGapBytes())
                .isEqualTo(2_516_582);
    }

    @Test
    void rejectsNegativeOverride() {
        System.setProperty(PROPERTY, "-1");
        assertThatIllegalArgumentException()
                .isThrownBy(CrossColumnCoalescingConfig::readMaxGapBytes)
                .withMessageContaining(PROPERTY)
                .withMessageContaining("non-negative");
    }

    @Test
    void rejectsMalformedOverride() {
        System.setProperty(PROPERTY, "64KiB");
        assertThatIllegalArgumentException()
                .isThrownBy(CrossColumnCoalescingConfig::readMaxGapBytes)
                .withMessageContaining(PROPERTY)
                .withMessageContaining("integer byte count");
    }
}
