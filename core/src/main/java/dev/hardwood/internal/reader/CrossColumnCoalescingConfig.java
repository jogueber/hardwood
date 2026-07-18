/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader;

final class CrossColumnCoalescingConfig {

    static final String MAX_GAP_PROPERTY =
            "hardwood.internal.maxCrossColumnGapBytes";
    static final int DEFAULT_MAX_GAP_BYTES = 64 * 1024;

    private CrossColumnCoalescingConfig() {
    }

    static int readMaxGapBytes() {
        String configured = System.getProperty(MAX_GAP_PROPERTY);
        if (configured == null) {
            return DEFAULT_MAX_GAP_BYTES;
        }
        int value;
        try {
            value = Integer.parseInt(configured);
        }
        catch (NumberFormatException e) {
            throw new IllegalArgumentException(MAX_GAP_PROPERTY
                    + " must be an integer byte count: " + configured, e);
        }
        if (value < 0) {
            throw new IllegalArgumentException(MAX_GAP_PROPERTY
                    + " must be non-negative: " + value);
        }
        return value;
    }
}
