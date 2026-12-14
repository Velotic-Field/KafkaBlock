# KafkaThing

**Disclaimer**

This repository is provided "AS-IS" with **no warranty or support** given. This is not an official or supported product/use case. 

Download the extension package and user manual from the [1.2.0 release](https://github.com/Velotic-Field/KafkaBlock/releases/tag/1.2.0).

**Description**

An extension that allows you to send and receive messages from a Kafka server. 

The 1.2.0 source uses the Apache Kafka client and runs on ThingWorx 10.0 or later. It supports SASL/PLAIN authentication, partition selection when sending messages, and a background consumer that raises the KafkaMessageReceived event.

### Build from source

Use JDK 21 and place the ThingWorx 10.0 Extension SDK JARs in `twx-lib`. Run `./gradlew build` or `.\gradlew.bat build` on Windows. To use an SDK directory elsewhere, pass `-PthingworxSdkDir=/path/to/sdk`. The extension package is written to `build/distributions/KafkaExtension.zip`.

### Configuration

If you don't have a Kafka server already running, you can easily create one with docker-compose. Here is the docker-compose.yml file that was used for development.

```
version: '2'
services:
  zookeeper:
    image: wurstmeister/zookeeper
    ports:
      - "2181:2181"
  kafka:
    build: .
    ports:
      - "9092"
    environment:
      KAFKA_ADVERTISED_HOST_NAME: 10.128.49.181
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
```

It is based on [kafka-docker](https://github.com/wurstmeister/kafka-docker). For the Kafka advertised hostname, when doing this type of setup specify the IP address of the host machine.

To view the status of the Kafka server, it may be useful to install [Kafka-Manager](https://github.com/yahoo/kafka-manager), this will allow you to create topics and verify that the server is alive. You must have at least one topic defined in order for the test to complete. 

After importing the extension, create a Thing from the KafkaThing template. Set the Kafka bootstrap server, topic, consumer group, and poll timeout in its ConnectionInfo configuration. For SASL/PLAIN, configure the username, password, security protocol, and SASL mechanism there.

### Services

- **sendMessage** sends a string message to a topic with an optional string key and integer partition.
- **receiveMessages** reads records from a topic into an InfoTable. Supply a Data Shape with string fields named value, key, offset, and partition. You can also set a message limit, a consumer group, and whether to read from the beginning of the assigned partitions.
- **startListening**, **stopListening**, and **isListening** control and report the status of the background listener.

## Online Documentation

This README file only contains basic setup instructions.  For more
comprehensive documentation, visit:

* [Basic Overview of Kafka](https://www.cloudkarafka.com/blog/2016-11-30-part1-kafka-for-beginners-what-is-apache-kafka.html)

- [Kafka Documentation](https://kafka.apache.org/documentation/)   
- [Apache Kafka Java client](https://kafka.apache.org/documentation/#api)
