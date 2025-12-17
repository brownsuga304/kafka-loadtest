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

package com.google.cloud.kafka.loadtest.publisher;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.cloud.pubsublite.CloudRegion;
import com.google.cloud.pubsublite.CloudZone;
import com.google.cloud.pubsublite.ProjectNumber;
import com.google.cloud.pubsublite.TopicName;
import com.google.cloud.pubsublite.TopicPath;
import com.google.cloud.pubsublite.cloudpubsub.MessagingBackend;
import com.google.cloud.pubsublite.cloudpubsub.Publisher;
import com.google.cloud.pubsublite.cloudpubsub.PublisherSettings;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.cloud.kafka.loadtest.config.LoadTestConfig;
import com.google.cloud.kafka.loadtest.metrics.MetricsCollector;
import com.google.cloud.kafka.loadtest.metrics.MetricsReporter;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Publisher load test - measures publish throughput and latency. */
public class PublisherLoadTest {
  private final LoadTestConfig config;
  private final MetricsCollector metrics;
  private final MetricsReporter reporter;
  private final AtomicBoolean running = new AtomicBoolean(false);
  private final AtomicLong messageCounter = new AtomicLong(0);

  public PublisherLoadTest(LoadTestConfig config, MetricsCollector metrics, boolean jsonOutput) {
    this.config = config;
    this.metrics = metrics;
    this.reporter = new MetricsReporter(metrics, jsonOutput);
  }

  public void run() throws Exception {
    System.out.println("=== Publisher Load Test ===");
    System.out.println();
    System.out.println(config);
    System.out.println();

    // Build topic path (project/zone not used for Kafka, but required by API)
    TopicPath topicPath =
        TopicPath.newBuilder()
            .setProject(ProjectNumber.of(1L))
            .setLocation(CloudZone.of(CloudRegion.of("us-central1"), 'a'))
            .setName(TopicName.of(config.getTopicName()))
            .build();

    // Create publisher settings
    PublisherSettings settings =
        PublisherSettings.newBuilder()
            .setTopicPath(topicPath)
            .setMessagingBackend(MessagingBackend.MANAGED_KAFKA)
            .setKafkaProperties(config.toProducerKafkaProperties())
            .build();

    // Create publisher
    Publisher publisher = Publisher.create(settings);

    try {
      System.out.println("Starting publisher...");
      publisher.startAsync().awaitRunning();
      System.out.println("Publisher started.");
      System.out.println();

      // Start metrics collection
      running.set(true);
      metrics.start(config.getWarmupSeconds());

      if (config.getWarmupSeconds() > 0) {
        System.out.println("Warmup period: " + config.getWarmupSeconds() + " seconds...");
      }

      // Create message payload
      byte[] payload = generatePayload(config.getMessageSize());

      // Track in-flight messages
      List<ApiFuture<String>> futures = new ArrayList<>();
      CountDownLatch completionLatch = new CountDownLatch(config.getNumMessages());

      // Execute publishing with multiple threads
      ExecutorService publishExecutor = Executors.newFixedThreadPool(config.getNumThreads());
      int messagesPerThread = config.getNumMessages() / config.getNumThreads();

      System.out.println("Publishing " + config.getNumMessages() + " messages...");
      System.out.println();

      long startTime = System.currentTimeMillis();

      for (int t = 0; t < config.getNumThreads(); t++) {
        final int threadId = t;
        publishExecutor.submit(
            () -> {
              try {
                for (int i = 0; i < messagesPerThread && running.get(); i++) {
                  long msgId = messageCounter.incrementAndGet();
                  String messageId = String.format("msg-%d-%d", threadId, msgId);

                  PubsubMessage.Builder messageBuilder =
                      PubsubMessage.newBuilder()
                          .setData(ByteString.copyFrom(payload))
                          .putAttributes("msg_id", messageId)
                          .putAttributes("thread", String.valueOf(threadId))
                          .putAttributes("timestamp", String.valueOf(System.currentTimeMillis()));

                  if (config.isEnableOrdering() && config.getOrderingKey() != null) {
                    messageBuilder.setOrderingKey(config.getOrderingKey());
                  }

                  PubsubMessage message = messageBuilder.build();
                  long publishStart = System.nanoTime();

                  ApiFuture<String> future = publisher.publish(message);

                  ApiFutures.addCallback(
                      future,
                      new ApiFutureCallback<String>() {
                        @Override
                        public void onSuccess(String result) {
                          long latencyMicros = (System.nanoTime() - publishStart) / 1000;
                          metrics.recordPublish(messageId, payload.length, latencyMicros);
                          completionLatch.countDown();
                        }

                        @Override
                        public void onFailure(Throwable t) {
                          metrics.recordPublishError();
                          completionLatch.countDown();
                        }
                      },
                      MoreExecutors.directExecutor());

                  // Print progress every second
                  if (msgId % 1000 == 0) {
                    String phase = metrics.isWarmupComplete() ? "RUNNING" : "WARMUP";
                    reporter.printProgress(phase);
                  }
                }
              } catch (Exception e) {
                System.err.println("Publisher thread error: " + e.getMessage());
              }
            });
      }

      // Wait for all messages to complete
      boolean completed = completionLatch.await(5, TimeUnit.MINUTES);
      long endTime = System.currentTimeMillis();

      running.set(false);
      metrics.end();

      // Shutdown executor
      publishExecutor.shutdown();
      publishExecutor.awaitTermination(30, TimeUnit.SECONDS);

      reporter.clearProgress();

      if (!completed) {
        System.out.println("WARNING: Not all messages completed within timeout");
      }

      System.out.println();
      System.out.println("Publishing complete. Total time: " + (endTime - startTime) + " ms");

      // Report results
      reporter.report();

    } finally {
      System.out.println();
      System.out.println("Stopping publisher...");
      publisher.stopAsync().awaitTerminated(30, TimeUnit.SECONDS);
      System.out.println("Done.");
    }
  }

  private byte[] generatePayload(int size) {
    byte[] payload = new byte[size];
    new Random().nextBytes(payload);
    return payload;
  }
}
