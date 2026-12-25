/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.client.read;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.slf4j.Logger;

import org.apache.celeborn.common.protocol.PartitionLocation;

public class SlowChunkFetchLoggerSuiteJ {
  private final PartitionLocation location =
      new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY);

  private static long startedAgo(long ms) {
    return System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(ms);
  }

  @Test
  public void testLogsWhenAtOrAboveThreshold() {
    Logger logger = mock(Logger.class);
    assertTrue(
        SlowChunkFetchLogger.logIfSlow(
            logger, "worker", startedAgo(200), 100, location, "k", 3, 8));
    verify(logger).warn(anyString(), any(Object[].class));
  }

  @Test
  public void testNoLogBelowThreshold() {
    Logger logger = mock(Logger.class);
    assertFalse(
        SlowChunkFetchLogger.logIfSlow(
            logger, "worker", System.nanoTime(), 60_000, location, "k", 3, 8));
    verify(logger, never()).warn(anyString(), any(Object[].class));
  }

  @Test
  public void testZeroThresholdDisables() {
    Logger logger = mock(Logger.class);
    assertFalse(
        SlowChunkFetchLogger.logIfSlow(logger, "dfs", startedAgo(10_000), 0, location, "k", 3, 8));
    verify(logger, never()).warn(anyString(), any(Object[].class));
  }
}
