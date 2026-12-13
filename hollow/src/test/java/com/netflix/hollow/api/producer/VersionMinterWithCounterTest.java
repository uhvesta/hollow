/*
 *  Copyright 2016-2019 Netflix, Inc.
 *
 *     Licensed under the Apache License, Version 2.0 (the "License");
 *     you may not use this file except in compliance with the License.
 *     You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *     Unless required by applicable law or agreed to in writing, software
 *     distributed under the License is distributed on an "AS IS" BASIS,
 *     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *     See the License for the specific language governing permissions and
 *     limitations under the License.
 *
 */
package com.netflix.hollow.api.producer;

import static org.junit.Assert.assertTrue;

import org.junit.Test;

public class VersionMinterWithCounterTest {

    @Test
    public void versionsIncreaseMonotonicallyAcrossBackwardClockJump() {
        VersionMinterWithCounter minter = new VersionMinterWithCounter();
        long now = System.currentTimeMillis();

        long v1 = minter.mint(now);
        long v2 = minter.mint(now - 60_000L);
        long v3 = minter.mint(now - 3_600_000L);

        assertTrue("Expected v2 (" + v2 + ") > v1 (" + v1 + ")", v2 > v1);
        assertTrue("Expected v3 (" + v3 + ") > v2 (" + v2 + ")", v3 > v2);
    }

    @Test
    public void versionsIncreaseMonotonicallyBeyond1000MintsPerSecond() {
        VersionMinterWithCounter minter = new VersionMinterWithCounter();
        long fixedTime = System.currentTimeMillis();

        long prev = minter.mint(fixedTime);
        for (int i = 0; i < 1500; i++) {
            long next = minter.mint(fixedTime);
            assertTrue("Expected next (" + next + ") > prev (" + prev + ") at iteration " + i, next > prev);
            prev = next;
        }
    }

    @Test
    public void versionsIncreaseAcrossDistinctInstances() {
        VersionMinterWithCounter first = new VersionMinterWithCounter();
        VersionMinterWithCounter second = new VersionMinterWithCounter();
        long now = System.currentTimeMillis();

        long v1 = first.mint(now);
        long v2 = second.mint(now - 10_000L);

        assertTrue("Expected v2 (" + v2 + ") > v1 (" + v1 + ")", v2 > v1);
    }
}
