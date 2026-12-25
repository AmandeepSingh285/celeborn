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

import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;

import org.apache.celeborn.common.protocol.PartitionLocation;

/** Logs a warning when fetching a single chunk takes longer than a configured threshold. */
final class SlowChunkFetchLogger {

  private SlowChunkFetchLogger() {}

  static boolean isSlow(long elapsedNanos, long thresholdMs) {
    return thresholdMs > 0 && TimeUnit.NANOSECONDS.toMillis(elapsedNanos) >= thresholdMs;
  }

  /** @return true if the fetch was slow and a warning was logged */
  static boolean logIfSlow(
      Logger logger,
      String readerType,
      long startNanos,
      long thresholdMs,
      PartitionLocation location,
      String shuffleKey,
      int chunkIndex,
      long chunkSize) {
    long elapsedNanos = System.nanoTime() - startNanos;
    if (!isSlow(elapsedNanos, thresholdMs)) {
      return false;
    }
    logger.warn(
        "Slow chunk fetch ({}): chunk {} of shuffle {} took {}ms (threshold {}ms), size {} bytes,"
            + " partition {}/{}",
        readerType,
        chunkIndex,
        shuffleKey,
        TimeUnit.NANOSECONDS.toMillis(elapsedNanos),
        thresholdMs,
        chunkSize,
        location.getFileName(),
        location.hostAndPorts());
    return true;
  }
}
