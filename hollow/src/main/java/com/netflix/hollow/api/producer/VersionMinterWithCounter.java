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

import com.netflix.hollow.api.producer.HollowProducer.VersionMinter;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A {@link VersionMinter}, which combines a timestamp with a repeating 3-digit sequence number
 *
 * @author Tim Taylor {@literal<tim@toolbear.io>}
 */
public class VersionMinterWithCounter implements VersionMinter {

    private static final AtomicInteger versionCounter = new AtomicInteger();
    private static final AtomicLong lastVersion = new AtomicLong();

    /**
     * Create a new state version.<p>
     *
     * State versions should be ascending -- later states have greater versions.<p>
     *
     * Here we use an easily readable timestamp format.
     *
     * @return a new state version
     */
    public long mint() {
        return mint(System.currentTimeMillis());
    }

    long mint(long currentTimeMillis) {
        SimpleDateFormat dateFormat = new SimpleDateFormat("yyyyMMddHHmmss");
        dateFormat.setTimeZone(TimeZone.getTimeZone("UTC"));
        String formattedDate = dateFormat.format(new Date(currentTimeMillis));

        int counter = Math.floorMod(versionCounter.incrementAndGet(), 1000);
        String versionStr = formattedDate + String.format("%03d", counter);
        long candidate = Long.parseLong(versionStr);

        return lastVersion.updateAndGet(prev -> Math.max(prev + 1, candidate));
    }
}
