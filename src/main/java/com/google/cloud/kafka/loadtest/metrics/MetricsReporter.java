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

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.util.LinkedHashMap;
import java.util.Map;

/** Reports load test metrics to console or JSON. */
public class MetricsReporter {
  private final MetricsCollector metrics;
  private final boolean jsonOutput;

  public MetricsReporter(MetricsCollector metrics, boolean jsonOutput) {
    this.metrics = metrics;
    this.jsonOutput = jsonOutput;
  }

  /** Prints the full metrics report. */
  public void report() {
    if (jsonOutput) {
      reportJson();
    } else {
      reportConsole();
    }
  }

  private void reportConsole() {
    System.out.println();
    System.out.println("=".repeat(60));
    System.out.println("                    LOAD TEST RESULTS");
    System.out.println("=".repeat(60));
    System.out.println();

    // Summary
    System.out.printf("Duration:           %.1f s%n", metrics.getDurationMs() / 1000.0);
    System.out.printf("Messages Sent:      %,d%n", metrics.getMessagesSent());
    System.out.printf("Messages Received:  %,d%n", metrics.getMessagesReceived());
    System.out.printf(
        "Message Loss:       %,d (%.2f%%)%n", metrics.getMessagesLost(), metrics.getMessageLossRate());
    System.out.println();

    // Errors
    if (metrics.getPublishErrors() > 0 || metrics.getReceiveErrors() > 0) {
      System.out.println("Errors:");
      System.out.printf("  Publish Errors:   %,d%n", metrics.getPublishErrors());
      System.out.printf("  Receive Errors:   %,d%n", metrics.getReceiveErrors());
      System.out.println();
    }

    // Throughput
    System.out.println("Throughput:");
    System.out.printf(
        "  Publisher:        %,.0f msg/sec (%.2f MB/sec)%n",
        metrics.getPublishThroughputMsgSec(), metrics.getPublishThroughputMBSec());
    System.out.printf(
        "  Subscriber:       %,.0f msg/sec (%.2f MB/sec)%n",
        metrics.getReceiveThroughputMsgSec(), metrics.getReceiveThroughputMBSec());
    System.out.println();

    // Publish Latency
    if (metrics.getPublishLatencyCount() > 0) {
      System.out.println("Publish Latency:");
      System.out.printf("  p50:              %.2f ms%n", metrics.getPublishLatencyMs(50));
      System.out.printf("  p95:              %.2f ms%n", metrics.getPublishLatencyMs(95));
      System.out.printf("  p99:              %.2f ms%n", metrics.getPublishLatencyMs(99));
      System.out.printf("  max:              %.2f ms%n", metrics.getPublishLatencyMs(100));
      System.out.println();
    }

    // End-to-End Latency
    if (metrics.getEndToEndLatencyCount() > 0) {
      System.out.println("End-to-End Latency:");
      System.out.printf("  p50:              %.2f ms%n", metrics.getEndToEndLatencyMs(50));
      System.out.printf("  p95:              %.2f ms%n", metrics.getEndToEndLatencyMs(95));
      System.out.printf("  p99:              %.2f ms%n", metrics.getEndToEndLatencyMs(99));
      System.out.printf("  max:              %.2f ms%n", metrics.getEndToEndLatencyMs(100));
      System.out.println();
    }

    System.out.println("=".repeat(60));
  }

  private void reportJson() {
    Map<String, Object> report = new LinkedHashMap<>();

    // Summary
    report.put("duration_seconds", metrics.getDurationMs() / 1000.0);
    report.put("messages_sent", metrics.getMessagesSent());
    report.put("messages_received", metrics.getMessagesReceived());
    report.put("messages_lost", metrics.getMessagesLost());
    report.put("message_loss_rate", metrics.getMessageLossRate());

    // Errors
    report.put("publish_errors", metrics.getPublishErrors());
    report.put("receive_errors", metrics.getReceiveErrors());

    // Throughput
    Map<String, Object> throughput = new LinkedHashMap<>();
    throughput.put("publish_msg_per_sec", metrics.getPublishThroughputMsgSec());
    throughput.put("publish_mb_per_sec", metrics.getPublishThroughputMBSec());
    throughput.put("receive_msg_per_sec", metrics.getReceiveThroughputMsgSec());
    throughput.put("receive_mb_per_sec", metrics.getReceiveThroughputMBSec());
    report.put("throughput", throughput);

    // Publish Latency
    if (metrics.getPublishLatencyCount() > 0) {
      Map<String, Double> publishLatency = new LinkedHashMap<>();
      publishLatency.put("p50_ms", metrics.getPublishLatencyMs(50));
      publishLatency.put("p95_ms", metrics.getPublishLatencyMs(95));
      publishLatency.put("p99_ms", metrics.getPublishLatencyMs(99));
      publishLatency.put("max_ms", metrics.getPublishLatencyMs(100));
      report.put("publish_latency", publishLatency);
    }

    // End-to-End Latency
    if (metrics.getEndToEndLatencyCount() > 0) {
      Map<String, Double> e2eLatency = new LinkedHashMap<>();
      e2eLatency.put("p50_ms", metrics.getEndToEndLatencyMs(50));
      e2eLatency.put("p95_ms", metrics.getEndToEndLatencyMs(95));
      e2eLatency.put("p99_ms", metrics.getEndToEndLatencyMs(99));
      e2eLatency.put("max_ms", metrics.getEndToEndLatencyMs(100));
      report.put("end_to_end_latency", e2eLatency);
    }

    Gson gson = new GsonBuilder().setPrettyPrinting().create();
    System.out.println(gson.toJson(report));
  }

  /** Prints progress during test. */
  public void printProgress(String phase) {
    if (!jsonOutput) {
      System.out.printf(
          "\r[%s] Sent: %,d | Received: %,d | Pub: %,.0f msg/s | Sub: %,.0f msg/s",
          phase,
          metrics.getMessagesSent(),
          metrics.getMessagesReceived(),
          metrics.getPublishThroughputMsgSec(),
          metrics.getReceiveThroughputMsgSec());
    }
  }

  /** Clears the progress line. */
  public void clearProgress() {
    if (!jsonOutput) {
      System.out.print("\r" + " ".repeat(80) + "\r");
    }
  }
}
