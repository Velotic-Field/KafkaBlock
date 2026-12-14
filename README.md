# KafkaBlock for ThingWorx

KafkaBlock lets a ThingWorx Thing publish messages to Apache Kafka, read records into an InfoTable, and listen for incoming messages in the background.

**Latest release:** [KafkaBlock 1.2.0](https://github.com/Velotic-Field/KafkaBlock/releases/tag/1.2.0) for ThingWorx 10.0 or later. The release includes the extension ZIP and a user manual.

## Install and configure

1. Download `KafkaExtension.zip` from the release and import it in ThingWorx Composer.
2. Create a Thing from the `KafkaThing` template.
3. In the Thing's `ConnectionInfo` table, set `serverName` to the Kafka bootstrap address in `host:port` form. Set the client ID, default topic, consumer group, and poll timeout in seconds.
4. For a SASL/PLAIN broker, set the username, password, security protocol, and SASL mechanism to match the broker. For the local plaintext broker below, leave the username and password blank.

### Services and events

| Service or event | Purpose |
| --- | --- |
| `sendMessage` | Publish a string message to a topic with an optional string key and partition number. |
| `receiveMessages` | Read records into an InfoTable. Supply a Data Shape with string fields `value`, `key`, `offset`, and `partition`. You can also set a message limit, a consumer group, and whether to read from the beginning of the assigned partitions. |
| `startListening`, `stopListening`, `isListening` | Control and check the background listener for the configured topic. |
| `KafkaMessageReceived` | The background listener raises this event for incoming records. It references the `KafkaMessageEventShape` Data Shape. See the release manual for event setup. |

## Try it with Kafka in Docker

This single-broker KRaft example uses the official Apache Kafka 3.9.1 image. It uses plaintext and binds the host port to loopback for local development.

Save this as `compose.yaml` in an empty directory.

```yaml
services:
  kafka:
    image: apache/kafka:3.9.1
    ports:
      - "127.0.0.1:19092:19092"
    environment:
      KAFKA_NODE_ID: "1"
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: INTERNAL://:9092,CONTROLLER://:9093,HOST://:19092
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,HOST://127.0.0.1:19092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
networks:
  default:
    name: kafkablock-dev
```

Start the broker, then create the demo topic. If Kafka is still starting, wait a few seconds and retry the topic command.

```sh
docker compose up -d
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic twx-demo --partitions 1 --replication-factor 1
```

- **ThingWorx running on the Docker host.** Use `127.0.0.1:19092` as `serverName`.
- **ThingWorx running in Docker.** Run `docker network connect kafkablock-dev thingworx`, substituting your ThingWorx container name. Use `kafka:9092` as `serverName`.

Set `topicName` to `twx-demo` and run `sendMessage` with that topic and a message such as `Hello from ThingWorx`. To verify the message arrived, read the first record from the demo topic.

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic twx-demo --from-beginning --max-messages 1 --timeout-ms 10000
```

When finished, disconnect the ThingWorx container from `kafkablock-dev` if you attached it, then run `docker compose down`. For more broker commands, see the [Apache Kafka 3.9 quickstart](https://kafka.apache.org/39/getting-started/quickstart/).

## Build from source

Use JDK 21 and place the ThingWorx 10.0 Extension SDK JARs in `twx-lib`. Run `./gradlew build` or `.\gradlew.bat build` on Windows. To use an SDK directory elsewhere, pass `-PthingworxSdkDir=/path/to/sdk`. The package is written to `build/distributions/KafkaExtension.zip`.

<!-- VELOTIC-LEGAL-START (INTERIM) -->
### Disclaimer
This sample code is not a Velotic product, is not supported by Velotic, and has not been reviewed for security. Velotic will not accept support cases for it and has no obligation to maintain, update or fix it. It was written for specific product versions at a specific point in time and may not work with other versions. You assume all risk of using it, including security risk.

### License
MIT License

Copyright (c) 2026 InnovatePro Management USA LLC d/b/a Velotic

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
<!-- VELOTIC-LEGAL-END -->

Third-party dependencies retain their respective licenses.
