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

package com.google.cloud.kafka.loadtest.endtoend;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.cloud.pubsub.v1.AckReplyConsumer;
import com.google.cloud.pubsub.v1.MessageReceiver;
import com.google.cloud.pubsublite.CloudRegion;
import com.google.cloud.pubsublite.CloudZone;
import com.google.cloud.pubsublite.ProjectNumber;
import com.google.cloud.pubsublite.SubscriptionName;
import com.google.cloud.pubsublite.SubscriptionPath;
import com.google.cloud.pubsublite.TopicName;
import com.google.cloud.pubsublite.TopicPath;
import com.google.cloud.pubsublite.cloudpubsub.FlowControlSettings;
import com.google.cloud.pubsublite.cloudpubsub.MessagingBackend;
import com.google.cloud.pubsublite.cloudpubsub.Publisher;
import com.google.cloud.pubsublite.cloudpubsub.PublisherSettings;
import com.google.cloud.pubsublite.cloudpubsub.Subscriber;
import com.google.cloud.pubsublite.cloudpubsub.SubscriberSettings;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.cloud.kafka.loadtest.config.LoadTestConfig;
import com.google.cloud.kafka.loadtest.metrics.MetricsCollector;
import com.google.cloud.kafka.loadtest.metrics.MetricsReporter;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** End-to-end load test - runs publisher and subscriber together, measuring latency and durability. */
public class EndToEndLoadTest {
  private final LoadTestConfig config;
  private final MetricsCollector metrics;
  private final MetricsReporter reporter;
  private final AtomicBoolean running = new AtomicBoolean(false);
  private final AtomicLong messageCounter = new AtomicLong(0);

  public EndToEndLoadTest(LoadTestConfig config, MetricsCollector metrics, boolean jsonOutput) {
    this.config = config;
    this.metrics = metrics;
    this.reporter = new MetricsReporter(metrics, jsonOutput);
  }

  public void run() throws Exception {
    System.out.println("=== End-to-End Load Test ===");
    System.out.println();
    System.out.println(config);
    System.out.println();

    // Build paths
    TopicPath topicPath =
        TopicPath.newBuilder()
            .setProject(ProjectNumber.of(1L))
            .setLocation(CloudZone.of(CloudRegion.of("us-central1"), 'a'))
            .setName(TopicName.of(config.getTopicName()))
            .build();

    SubscriptionPath subscriptionPath =
        SubscriptionPath.newBuilder()
            .setProject(ProjectNumber.of(1L))
            .setLocation(CloudZone.of(CloudRegion.of("us-central1"), 'a'))
            .setName(SubscriptionName.of(config.getTopicName()))
            .build();

    // Create message receiver
    CountDownLatch receiveLatch = new CountDownLatch(config.getNumMessages());
    MessageReceiver receiver =
        new MessageReceiver() {
          @Override
          public void receiveMessage(PubsubMessage message, AckReplyConsumer consumer) {
            try {
              String messageId = message.getAttributesOrDefault("msg_id", message.getMessageId());
              int messageSize = message.getData().size();

              metrics.recordReceive(messageId, messageSize);
              consumer.ack();
              receiveLatch.countDown();

              // Print progress periodically
              if (metrics.getMessagesReceived() % 500 == 0) {
                String phase = metrics.isWarmupComplete() ? "RUNNING" : "WARMUP";
                reporter.printProgress(phase);
              }
            } catch (Exception e) {
              metrics.recordReceiveError();
              consumer.nack();
            }
          }
        };

    // Create publisher settings
    PublisherSettings publisherSettings =
        PublisherSettings.newBuilder()
            .setTopicPath(topicPath)
            .setMessagingBackend(MessagingBackend.MANAGED_KAFKA)
            .setKafkaProperties(config.toProducerKafkaProperties())
            .build();

    // Create subscriber settings
    SubscriberSettings subscriberSettings =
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

    // Create publisher and subscriber
    Publisher publisher = Publisher.create(publisherSettings);
    Subscriber subscriber = Subscriber.create(subscriberSettings);

    try {
      // Start subscriber first so it's ready to receive
      System.out.println("Starting subscriber...");
      subscriber.startAsync().awaitRunning();
      System.out.println("Subscriber started.");

      // Brief pause to let subscriber connect
      Thread.sleep(2000);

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

      // Track in-flight publishes
      CountDownLatch publishLatch = new CountDownLatch(config.getNumMessages());

      // Execute publishing with multiple threads
      ExecutorService publishExecutor = Executors.newFixedThreadPool(config.getNumThreads());
      int messagesPerThread = config.getNumMessages() / config.getNumThreads();

      System.out.println("Publishing and receiving " + config.getNumMessages() + " messages...");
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
                          .putAttributes("send_time_ms", String.valueOf(System.currentTimeMillis()));

                  if (config.isEnableOrdering() && config.getOrderingKey() != null) {
                    messageBuilder.setOrderingKey(config.getOrderingKey());
                  }

                  PubsubMessage message = messageBuilder.build();
                  long publishStart = System.nanoTime();

                  // Track message for durability verification
                  metrics.trackSentMessage(messageId);

                  ApiFuture<String> future = publisher.publish(message);

                  ApiFutures.addCallback(
                      future,
                      new ApiFutureCallback<String>() {
                        @Override
                        public void onSuccess(String result) {
                          long latencyMicros = (System.nanoTime() - publishStart) / 1000;
                          metrics.recordPublish(messageId, payload.length, latencyMicros);
                          publishLatch.countDown();
                        }

                        @Override
                        public void onFailure(Throwable t) {
                          metrics.recordPublishError();
                          publishLatch.countDown();
                        }
                      },
                      MoreExecutors.directExecutor());

                  // Small delay to avoid overwhelming
                  if (msgId % 100 == 0) {
                    Thread.sleep(1);
                  }
                }
              } catch (Exception e) {
                System.err.println("Publisher thread error: " + e.getMessage());
              }
            });
      }

      // Wait for all publishes to complete
      System.out.println("Waiting for publishes to complete...");
      boolean publishComplete = publishLatch.await(5, TimeUnit.MINUTES);

      // Wait for all receives
      System.out.println();
      System.out.println("Waiting for receives to complete (timeout: 2 minutes)...");
      boolean receiveComplete = receiveLatch.await(2, TimeUnit.MINUTES);

      long endTime = System.currentTimeMillis();

      running.set(false);
      metrics.end();

      // Shutdown publisher executor
      publishExecutor.shutdown();
      publishExecutor.awaitTermination(30, TimeUnit.SECONDS);

      reporter.clearProgress();

      System.out.println();
      System.out.println("Test complete. Total time: " + (endTime - startTime) + " ms");

      if (!publishComplete) {
        System.out.println("WARNING: Not all publishes completed within timeout");
      }
      if (!receiveComplete) {
        System.out.println("WARNING: Not all receives completed within timeout");
      }

      // Report results
      reporter.report();

      // Durability check
      System.out.println();
      if (metrics.getMessagesLost() == 0) {
        System.out.println("DURABILITY CHECK: PASSED - All messages received!");
      } else {
        System.out.printf(
            "DURABILITY CHECK: FAILED - %d messages lost (%.2f%%)%n",
            metrics.getMessagesLost(), metrics.getMessageLossRate());
      }

    } finally {
      System.out.println();
      System.out.println("Stopping subscriber...");
      subscriber.stopAsync().awaitTerminated(30, TimeUnit.SECONDS);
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
