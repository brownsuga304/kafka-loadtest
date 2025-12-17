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

package com.google.cloud.kafka.loadtest.subscriber;

import com.google.cloud.pubsub.v1.AckReplyConsumer;
import com.google.cloud.pubsub.v1.MessageReceiver;
import com.google.cloud.pubsublite.CloudRegion;
import com.google.cloud.pubsublite.CloudZone;
import com.google.cloud.pubsublite.ProjectNumber;
import com.google.cloud.pubsublite.SubscriptionName;
import com.google.cloud.pubsublite.SubscriptionPath;
import com.google.cloud.pubsublite.cloudpubsub.FlowControlSettings;
import com.google.cloud.pubsublite.cloudpubsub.MessagingBackend;
import com.google.cloud.pubsublite.cloudpubsub.Subscriber;
import com.google.cloud.pubsublite.cloudpubsub.SubscriberSettings;
import com.google.cloud.kafka.loadtest.config.LoadTestConfig;
import com.google.cloud.kafka.loadtest.metrics.MetricsCollector;
import com.google.cloud.kafka.loadtest.metrics.MetricsReporter;
import com.google.pubsub.v1.PubsubMessage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Subscriber load test - measures receive throughput. */
public class SubscriberLoadTest {
  private final LoadTestConfig config;
  private final MetricsCollector metrics;
  private final MetricsReporter reporter;
  private final AtomicBoolean running = new AtomicBoolean(false);

  public SubscriberLoadTest(LoadTestConfig config, MetricsCollector metrics, boolean jsonOutput) {
    this.config = config;
    this.metrics = metrics;
    this.reporter = new MetricsReporter(metrics, jsonOutput);
  }

  public void run() throws Exception {
    System.out.println("=== Subscriber Load Test ===");
    System.out.println();
    System.out.println(config);
    System.out.println();

    // Build subscription path
    SubscriptionPath subscriptionPath =
        SubscriptionPath.newBuilder()
            .setProject(ProjectNumber.of(1L))
            .setLocation(CloudZone.of(CloudRegion.of("us-central1"), 'a'))
            .setName(SubscriptionName.of(config.getTopicName()))
            .build();

    // Create message receiver
    MessageReceiver receiver =
        new MessageReceiver() {
          @Override
          public void receiveMessage(PubsubMessage message, AckReplyConsumer consumer) {
            try {
              String messageId =
                  message.getAttributesOrDefault("msg_id", message.getMessageId());
              int messageSize = message.getData().size();

              metrics.recordReceive(messageId, messageSize);
              consumer.ack();

              // Print progress periodically
              if (metrics.getMessagesReceived() % 1000 == 0) {
                String phase = metrics.isWarmupComplete() ? "RUNNING" : "WARMUP";
                reporter.printProgress(phase);
              }
            } catch (Exception e) {
              metrics.recordReceiveError();
              consumer.nack();
            }
          }
        };

    // Create subscriber settings
    SubscriberSettings settings =
        SubscriberSettings.newBuilder()
            .setSubscriptionPath(subscriptionPath)
            .setReceiver(receiver)
            .setPerPartitionFlowControlSettings(
                FlowControlSettings.builder()
                    .setMessagesOutstanding(10000)
                    .setBytesOutstanding(100 * 1024 * 1024) // 100MB
                    .build())
            .setMessagingBackend(MessagingBackend.MANAGED_KAFKA)
            .setKafkaProperties(config.toConsumerKafkaProperties())
            .build();

    // Create subscriber
    Subscriber subscriber = Subscriber.create(settings);

    try {
      System.out.println("Starting subscriber...");
      subscriber.startAsync().awaitRunning();
      System.out.println("Subscriber started.");
      System.out.println();

      // Start metrics collection
      running.set(true);
      metrics.start(config.getWarmupSeconds());

      if (config.getWarmupSeconds() > 0) {
        System.out.println("Warmup period: " + config.getWarmupSeconds() + " seconds...");
      }

      System.out.println(
          "Receiving messages for " + config.getDurationSeconds() + " seconds...");
      System.out.println();

      // Run for the specified duration
      long endTime = System.currentTimeMillis() + (config.getDurationSeconds() * 1000L);

      while (System.currentTimeMillis() < endTime && running.get()) {
        Thread.sleep(1000);

        // Print progress
        String phase = metrics.isWarmupComplete() ? "RUNNING" : "WARMUP";
        reporter.printProgress(phase);
      }

      running.set(false);
      metrics.end();

      reporter.clearProgress();

      System.out.println();
      System.out.println("Subscriber test complete.");

      // Report results
      reporter.report();

    } finally {
      System.out.println();
      System.out.println("Stopping subscriber...");
      subscriber.stopAsync().awaitTerminated(30, TimeUnit.SECONDS);
      System.out.println("Done.");
    }
  }
}
