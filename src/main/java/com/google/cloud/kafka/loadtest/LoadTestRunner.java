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

package com.google.cloud.kafka.loadtest;

import com.google.cloud.kafka.loadtest.config.LoadTestConfig;
import com.google.cloud.kafka.loadtest.endtoend.EndToEndLoadTest;
import com.google.cloud.kafka.loadtest.metrics.MetricsCollector;
import com.google.cloud.kafka.loadtest.publisher.PublisherLoadTest;
import com.google.cloud.kafka.loadtest.subscriber.SubscriberLoadTest;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/** CLI for Kafka load testing. */
@Command(
    name = "kafka-loadtest",
    description = "Load testing tool for Google Managed Kafka",
    mixinStandardHelpOptions = true,
    version = "1.0.0",
    subcommands = {
      LoadTestRunner.PublishCommand.class,
      LoadTestRunner.SubscribeCommand.class,
      LoadTestRunner.E2ECommand.class
    })
public class LoadTestRunner implements Runnable {

  @Override
  public void run() {
    System.out.println("Kafka Load Test Tool");
    System.out.println();
    System.out.println("Usage: kafka-loadtest <command> [options]");
    System.out.println();
    System.out.println("Commands:");
    System.out.println("  publish     Run publisher load test");
    System.out.println("  subscribe   Run subscriber load test");
    System.out.println("  e2e         Run end-to-end load test");
    System.out.println();
    System.out.println("Use --help for more information.");
  }

  public static void main(String[] args) {
    int exitCode = new CommandLine(new LoadTestRunner()).execute(args);
    System.exit(exitCode);
  }

  /** Shared options for all commands. */
  static class CommonOptions {
    @Option(
        names = {"-b", "--bootstrap"},
        required = true,
        description = "Kafka bootstrap servers (e.g., bootstrap.mycluster.us-central1.managedkafka.myproject.cloud.goog:9092)")
    String bootstrapServers;

    @Option(
        names = {"-t", "--topic"},
        required = true,
        description = "Kafka topic name")
    String topic;

    @Option(
        names = {"--json"},
        description = "Output results in JSON format")
    boolean jsonOutput = false;

    @Option(
        names = {"--warmup"},
        description = "Warmup period in seconds (default: 5)")
    int warmupSeconds = 5;
  }

  /** Publisher load test command. */
  @Command(
      name = "publish",
      description = "Run publisher load test - measures publish throughput and latency")
  static class PublishCommand implements Runnable {

    @CommandLine.Mixin CommonOptions common;

    @Option(
        names = {"-n", "--messages"},
        description = "Number of messages to publish (default: 10000)")
    int numMessages = 10000;

    @Option(
        names = {"-s", "--size"},
        description = "Message size in bytes (default: 1024)")
    int messageSize = 1024;

    @Option(
        names = {"--threads"},
        description = "Number of publisher threads (default: 1)")
    int numThreads = 1;

    @Option(
        names = {"--ordering-key"},
        description = "Enable ordering with the specified key")
    String orderingKey;

    @Override
    public void run() {
      try {
        LoadTestConfig config =
            new LoadTestConfig()
                .setBootstrapServers(common.bootstrapServers)
                .setTopicName(common.topic)
                .setNumMessages(numMessages)
                .setMessageSize(messageSize)
                .setNumThreads(numThreads)
                .setWarmupSeconds(common.warmupSeconds)
                .setEnableOrdering(orderingKey != null)
                .setOrderingKey(orderingKey);

        MetricsCollector metrics = new MetricsCollector();
        PublisherLoadTest test = new PublisherLoadTest(config, metrics, common.jsonOutput);
        test.run();
      } catch (Exception e) {
        System.err.println("Error: " + e.getMessage());
        e.printStackTrace();
        System.exit(1);
      }
    }
  }

  /** Subscriber load test command. */
  @Command(
      name = "subscribe",
      description = "Run subscriber load test - measures receive throughput")
  static class SubscribeCommand implements Runnable {

    @CommandLine.Mixin CommonOptions common;

    @Option(
        names = {"-d", "--duration"},
        description = "Test duration in seconds (default: 60)")
    int durationSeconds = 60;

    @Option(
        names = {"-g", "--group-id"},
        description = "Consumer group ID (default: auto-generated)")
    String groupId;

    @Override
    public void run() {
      try {
        LoadTestConfig config =
            new LoadTestConfig()
                .setBootstrapServers(common.bootstrapServers)
                .setTopicName(common.topic)
                .setDurationSeconds(durationSeconds)
                .setGroupId(groupId)
                .setWarmupSeconds(common.warmupSeconds);

        MetricsCollector metrics = new MetricsCollector();
        SubscriberLoadTest test = new SubscriberLoadTest(config, metrics, common.jsonOutput);
        test.run();
      } catch (Exception e) {
        System.err.println("Error: " + e.getMessage());
        e.printStackTrace();
        System.exit(1);
      }
    }
  }

  /** End-to-end load test command. */
  @Command(
      name = "e2e",
      description = "Run end-to-end load test - measures latency and verifies durability")
  static class E2ECommand implements Runnable {

    @CommandLine.Mixin CommonOptions common;

    @Option(
        names = {"-n", "--messages"},
        description = "Number of messages to send (default: 10000)")
    int numMessages = 10000;

    @Option(
        names = {"-s", "--size"},
        description = "Message size in bytes (default: 1024)")
    int messageSize = 1024;

    @Option(
        names = {"--threads"},
        description = "Number of publisher threads (default: 1)")
    int numThreads = 1;

    @Option(
        names = {"-g", "--group-id"},
        description = "Consumer group ID (default: auto-generated)")
    String groupId;

    @Option(
        names = {"--ordering-key"},
        description = "Enable ordering with the specified key")
    String orderingKey;

    @Override
    public void run() {
      try {
        LoadTestConfig config =
            new LoadTestConfig()
                .setBootstrapServers(common.bootstrapServers)
                .setTopicName(common.topic)
                .setNumMessages(numMessages)
                .setMessageSize(messageSize)
                .setNumThreads(numThreads)
                .setGroupId(groupId)
                .setWarmupSeconds(common.warmupSeconds)
                .setEnableOrdering(orderingKey != null)
                .setOrderingKey(orderingKey);

        MetricsCollector metrics = new MetricsCollector();
        EndToEndLoadTest test = new EndToEndLoadTest(config, metrics, common.jsonOutput);
        test.run();
      } catch (Exception e) {
        System.err.println("Error: " + e.getMessage());
        e.printStackTrace();
        System.exit(1);
      }
    }
  }
}
