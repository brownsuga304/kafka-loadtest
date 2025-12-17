/*
 * Copyright 2024 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.kafka.loadtest.metrics;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.HdrHistogram.Histogram;

/** Collects and aggregates load test metrics. */
public class MetricsCollector {
  // Histogram for latency tracking (max 60 seconds, 3 significant digits)
  private final Histogram publishLatency;
  private final Histogram endToEndLatency;

  // Counters
  private final AtomicLong messagesSent = new AtomicLong(0);
  private final AtomicLong messagesReceived = new AtomicLong(0);
  private final AtomicLong bytesSent = new AtomicLong(0);
  private final AtomicLong bytesReceived = new AtomicLong(0);
  private final AtomicLong publishErrors = new AtomicLong(0);
  private final AtomicLong receiveErrors = new AtomicLong(0);

  // Tracking sent messages for durability verification
  private final ConcurrentHashMap<String, Long> sentMessageTimestamps = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Boolean> receivedMessages = new ConcurrentHashMap<>();

  // Timing
  private volatile long startTimeMs;
  private volatile long endTimeMs;
  private volatile long warmupEndTimeMs;
  private volatile boolean isWarmup = true;

  public MetricsCollector() {
    // Histogram: 1 microsecond to 60 seconds with 3 significant digits
    this.publishLatency = new Histogram(60_000_000L, 3);
    this.endToEndLatency = new Histogram(60_000_000L, 3);
  }

  public void start(int warmupSeconds) {
    this.startTimeMs = System.currentTimeMillis();
    this.warmupEndTimeMs = startTimeMs + (warmupSeconds * 1000L);
    this.isWarmup = warmupSeconds > 0;
  }

  public void end() {
    this.endTimeMs = System.currentTimeMillis();
  }

  /** Records a published message. */
  public void recordPublish(String messageId, int messageBytes, long latencyMicros) {
    checkWarmup();
    if (!isWarmup) {
      messagesSent.incrementAndGet();
      bytesSent.addAndGet(messageBytes);
      synchronized (publishLatency) {
        publishLatency.recordValue(Math.min(latencyMicros, 60_000_000L));
      }
      sentMessageTimestamps.put(messageId, System.currentTimeMillis());
    }
  }

  /** Records a publish error. */
  public void recordPublishError() {
    publishErrors.incrementAndGet();
  }

  /** Records a received message. */
  public void recordReceive(String messageId, int messageBytes) {
    checkWarmup();
    if (!isWarmup) {
      messagesReceived.incrementAndGet();
      bytesReceived.addAndGet(messageBytes);
      receivedMessages.put(messageId, true);

      // Calculate end-to-end latency if we have the send timestamp
      Long sendTime = sentMessageTimestamps.get(messageId);
      if (sendTime != null) {
        long e2eLatencyMicros = (System.currentTimeMillis() - sendTime) * 1000;
        synchronized (endToEndLatency) {
          endToEndLatency.recordValue(Math.min(e2eLatencyMicros, 60_000_000L));
        }
      }
    }
  }

  /** Records a receive error. */
  public void recordReceiveError() {
    receiveErrors.incrementAndGet();
  }

  /** Tracks a message that was sent (for durability verification). */
  public void trackSentMessage(String messageId) {
    if (!isWarmup) {
      sentMessageTimestamps.put(messageId, System.currentTimeMillis());
    }
  }

  private void checkWarmup() {
    if (isWarmup && System.currentTimeMillis() >= warmupEndTimeMs) {
      isWarmup = false;
    }
  }

  public boolean isWarmupComplete() {
    checkWarmup();
    return !isWarmup;
  }

  // Getters for metrics
  public long getMessagesSent() {
    return messagesSent.get();
  }

  public long getMessagesReceived() {
    return messagesReceived.get();
  }

  public long getBytesSent() {
    return bytesSent.get();
  }

  public long getBytesReceived() {
    return bytesReceived.get();
  }

  public long getPublishErrors() {
    return publishErrors.get();
  }

  public long getReceiveErrors() {
    return receiveErrors.get();
  }

  public long getDurationMs() {
    long end = endTimeMs > 0 ? endTimeMs : System.currentTimeMillis();
    long start = warmupEndTimeMs > 0 ? warmupEndTimeMs : startTimeMs;
    return Math.max(1, end - start);
  }

  public double getPublishThroughputMsgSec() {
    return messagesSent.get() * 1000.0 / getDurationMs();
  }

  public double getPublishThroughputMBSec() {
    return bytesSent.get() / 1024.0 / 1024.0 * 1000.0 / getDurationMs();
  }

  public double getReceiveThroughputMsgSec() {
    return messagesReceived.get() * 1000.0 / getDurationMs();
  }

  public double getReceiveThroughputMBSec() {
    return bytesReceived.get() / 1024.0 / 1024.0 * 1000.0 / getDurationMs();
  }

  /** Gets publish latency percentile in milliseconds. */
  public double getPublishLatencyMs(double percentile) {
    synchronized (publishLatency) {
      return publishLatency.getValueAtPercentile(percentile) / 1000.0;
    }
  }

  /** Gets end-to-end latency percentile in milliseconds. */
  public double getEndToEndLatencyMs(double percentile) {
    synchronized (endToEndLatency) {
      return endToEndLatency.getValueAtPercentile(percentile) / 1000.0;
    }
  }

  public long getPublishLatencyCount() {
    synchronized (publishLatency) {
      return publishLatency.getTotalCount();
    }
  }

  public long getEndToEndLatencyCount() {
    synchronized (endToEndLatency) {
      return endToEndLatency.getTotalCount();
    }
  }

  /** Calculates message loss rate. */
  public double getMessageLossRate() {
    long sent = sentMessageTimestamps.size();
    long received = receivedMessages.size();
    if (sent == 0) return 0;
    return (sent - received) * 100.0 / sent;
  }

  public long getMessagesLost() {
    return Math.max(0, sentMessageTimestamps.size() - receivedMessages.size());
  }

  /** Resets all metrics. */
  public void reset() {
    messagesSent.set(0);
    messagesReceived.set(0);
    bytesSent.set(0);
    bytesReceived.set(0);
    publishErrors.set(0);
    receiveErrors.set(0);
    sentMessageTimestamps.clear();
    receivedMessages.clear();
    synchronized (publishLatency) {
      publishLatency.reset();
    }
    synchronized (endToEndLatency) {
      endToEndLatency.reset();
    }
    startTimeMs = 0;
    endTimeMs = 0;
    warmupEndTimeMs = 0;
    isWarmup = true;
  }
}
