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

package com.google.cloud.kafka.loadtest.config;

import java.util.HashMap;
import java.util.Map;

/** Configuration for load tests. */
public class LoadTestConfig {
  private String bootstrapServers;
  private String topicName;
  private int numMessages = 10000;
  private int messageSize = 1024;
  private int numThreads = 1;
  private String groupId;
  private int durationSeconds = 60;
  private int warmupSeconds = 5;
  private boolean enableOrdering = false;
  private String orderingKey = null;

  public LoadTestConfig() {}

  public String getBootstrapServers() {
    return bootstrapServers;
  }

  public LoadTestConfig setBootstrapServers(String bootstrapServers) {
    this.bootstrapServers = bootstrapServers;
    return this;
  }

  public String getTopicName() {
    return topicName;
  }

  public LoadTestConfig setTopicName(String topicName) {
    this.topicName = topicName;
    return this;
  }

  public int getNumMessages() {
    return numMessages;
  }

  public LoadTestConfig setNumMessages(int numMessages) {
    this.numMessages = numMessages;
    return this;
  }

  public int getMessageSize() {
    return messageSize;
  }

  public LoadTestConfig setMessageSize(int messageSize) {
    this.messageSize = messageSize;
    return this;
  }

  public int getNumThreads() {
    return numThreads;
  }

  public LoadTestConfig setNumThreads(int numThreads) {
    this.numThreads = numThreads;
    return this;
  }

  public String getGroupId() {
    if (groupId == null) {
      return "loadtest-" + System.currentTimeMillis();
    }
    return groupId;
  }

  public LoadTestConfig setGroupId(String groupId) {
    this.groupId = groupId;
    return this;
  }

  public int getDurationSeconds() {
    return durationSeconds;
  }

  public LoadTestConfig setDurationSeconds(int durationSeconds) {
    this.durationSeconds = durationSeconds;
    return this;
  }

  public int getWarmupSeconds() {
    return warmupSeconds;
  }

  public LoadTestConfig setWarmupSeconds(int warmupSeconds) {
    this.warmupSeconds = warmupSeconds;
    return this;
  }

  public boolean isEnableOrdering() {
    return enableOrdering;
  }

  public LoadTestConfig setEnableOrdering(boolean enableOrdering) {
    this.enableOrdering = enableOrdering;
    return this;
  }

  public String getOrderingKey() {
    return orderingKey;
  }

  public LoadTestConfig setOrderingKey(String orderingKey) {
    this.orderingKey = orderingKey;
    return this;
  }

  /** Creates Kafka properties configured for Google Managed Kafka with OAUTHBEARER auth. */
  public Map<String, Object> toKafkaProperties() {
    Map<String, Object> props = new HashMap<>();

    // Connection
    props.put("bootstrap.servers", bootstrapServers);

    // Google Managed Kafka authentication
    props.put("security.protocol", "SASL_SSL");
    props.put("sasl.mechanism", "OAUTHBEARER");
    props.put(
        "sasl.login.callback.handler.class",
        "com.google.cloud.hosted.kafka.auth.GcpLoginCallbackHandler");
    props.put(
        "sasl.jaas.config",
        "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;");

    return props;
  }

  /** Creates Kafka properties for producer. */
  public Map<String, Object> toProducerKafkaProperties() {
    Map<String, Object> props = toKafkaProperties();

    // Producer settings
    props.put("acks", "all");
    props.put("retries", 3);
    props.put("compression.type", "snappy");
    props.put("batch.size", 16384);
    props.put("linger.ms", 5);
    props.put("buffer.memory", 33554432);
    props.put("max.in.flight.requests.per.connection", 5);
    props.put("request.timeout.ms", 30000);

    return props;
  }

  /** Creates Kafka properties for consumer. */
  public Map<String, Object> toConsumerKafkaProperties() {
    Map<String, Object> props = toKafkaProperties();

    // Consumer settings
    props.put("group.id", getGroupId());
    props.put("enable.auto.commit", "false");
    props.put("auto.offset.reset", "earliest");
    props.put("max.poll.records", 500);
    props.put("session.timeout.ms", 30000);
    props.put("fetch.min.bytes", 1);
    props.put("fetch.max.wait.ms", 500);

    return props;
  }

  @Override
  public String toString() {
    return String.format(
        "LoadTestConfig{\n"
            + "  bootstrapServers='%s'\n"
            + "  topicName='%s'\n"
            + "  numMessages=%d\n"
            + "  messageSize=%d bytes\n"
            + "  numThreads=%d\n"
            + "  groupId='%s'\n"
            + "  durationSeconds=%d\n"
            + "  warmupSeconds=%d\n"
            + "  enableOrdering=%s\n"
            + "}",
        bootstrapServers,
        topicName,
        numMessages,
        messageSize,
        numThreads,
        getGroupId(),
        durationSeconds,
        warmupSeconds,
        enableOrdering);
  }
}
