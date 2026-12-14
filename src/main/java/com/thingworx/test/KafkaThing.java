package com.thingworx.test;

import ch.qos.logback.classic.Logger;
import com.thingworx.data.util.InfoTableInstanceFactory;
import com.thingworx.datashape.DataShape;
import com.thingworx.entities.utils.EntityUtilities;
import com.thingworx.logging.LogUtilities;
import com.thingworx.metadata.EventDefinition;
//import com.thingworx.common.utils.EventUtilities;
import com.thingworx.metadata.annotations.*;
import com.thingworx.relationships.RelationshipTypes;
import com.thingworx.things.Thing;
import com.thingworx.types.BaseTypes;
import com.thingworx.types.InfoTable;
import com.thingworx.types.collections.ValueCollection;
import com.thingworx.types.primitives.DatetimePrimitive;
import com.thingworx.metadata.annotations.ThingworxEventDefinition;
import com.thingworx.metadata.annotations.ThingworxEventDefinitions;


import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import org.joda.time.DateTime;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

@ThingworxConfigurationTableDefinitions(
        tables = {
                @ThingworxConfigurationTableDefinition(
                        name = "ConnectionInfo",
                        description = "Kafka Connection Settings",
                        isMultiRow = false,
                        dataShape = @ThingworxDataShapeDefinition(
                                fields = {
                                        @ThingworxFieldDefinition(name = "serverName",      description = "Kafka bootstrap server",  baseType = "STRING",   aspects = {"defaultValue:localhost:9092"}),
                                        @ThingworxFieldDefinition(name = "clientID",        description = "Kafka client id",         baseType = "STRING",   aspects = {"defaultValue:thingworx-client"}),
                                        @ThingworxFieldDefinition(name = "topicName",       description = "Default topic",           baseType = "STRING",   aspects = {"defaultValue:test-topic"}),
                                        @ThingworxFieldDefinition(name = "groupID",         description = "Consumer group",          baseType = "STRING",   aspects = {"defaultValue:thingworx-group"}),
                                        @ThingworxFieldDefinition(name = "timeout",         description = "Poll timeout (seconds)",  baseType = "NUMBER",   aspects = {"defaultValue:5"}),
                                        @ThingworxFieldDefinition(name = "username",        description = "Kafka username",          baseType = "STRING"),
                                        @ThingworxFieldDefinition(name = "password",        description = "Kafka password",          baseType = "PASSWORD"),
                                        @ThingworxFieldDefinition(name = "securityProtocol",description = "Security protocol",       baseType = "STRING",   aspects = {"defaultValue:SASL_PLAINTEXT"}),
                                        @ThingworxFieldDefinition(name = "saslMechanism",   description = "SASL mechanism",          baseType = "STRING",   aspects = {"defaultValue:PLAIN"})
                                }
                        )
                )
        }
)
@ThingworxEventDefinitions(events = {
        @ThingworxEventDefinition(
                name        = "KafkaMessageReceived",
                description = "Fired when a new message arrives on the configured Kafka topic",
                dataShape   = "KafkaMessageEventShape",
                category    = "Kafka",
                isInvocable = false
        )
})
public class KafkaThing extends Thing {

    protected static final Logger LOGGER =
            LogUtilities.getInstance().getApplicationLogger(KafkaThing.class);

    // Background listener state
    private final AtomicBoolean listenerRunning = new AtomicBoolean(false);
    private volatile Thread listenerThread = null;

    public KafkaThing() {
        LOGGER.info("KafkaThing initialized");
    }

    protected void initializeThing() throws Exception {
        LOGGER.info("initializeThing called — starting background Kafka listener");
        startBackgroundListener();
    }

    // Background listener

    private void startBackgroundListener() throws Exception {

        LOGGER.warn("startBackgroundListener() called");

        if (listenerRunning.get()) {
            LOGGER.warn("Listener already running");
            return;
        }

        String topic =
                (String) getConfigurationSetting(
                        "ConnectionInfo",
                        "topicName"
                );

        LOGGER.warn("Configured topic = " + topic);

        if (topic == null || topic.trim().isEmpty()) {
            LOGGER.error("No topic configured");
            return;
        }

        String baseGroup =
                (String) getConfigurationSetting(
                        "ConnectionInfo",
                        "groupID"
                );

        LOGGER.warn("Configured groupID = " + baseGroup);

        if (baseGroup == null || baseGroup.trim().isEmpty()) {
            baseGroup = "thingworx-group";
        }

        final String groupID = baseGroup;

        Number timeoutConfig =
                (Number) getConfigurationSetting(
                        "ConnectionInfo",
                        "timeout"
                );

        final long pollSeconds =
                (timeoutConfig != null)
                        ? timeoutConfig.longValue()
                        : 5L;

        LOGGER.warn("Poll timeout = " + pollSeconds);

        final String finalTopic = topic;

        listenerRunning.set(true);

        listenerThread = new Thread(() -> {

            LOGGER.warn("KAFKA THREAD STARTED");

            KafkaConsumer<String, String> consumer = null;

            try {

                LOGGER.warn("Building consumer properties");

                Properties props =
                        buildConsumerProperties(groupID);

                LOGGER.warn("BOOTSTRAP = " +
                        props.getProperty(
                                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG
                        ));

                consumer = new KafkaConsumer<>(props);

                LOGGER.warn("KafkaConsumer created");

                consumer.subscribe(
                        Collections.singletonList(finalTopic)
                );

                LOGGER.warn("Subscribed to topic = " + finalTopic);

                while (listenerRunning.get()) {

                    try {

                        LOGGER.warn("Polling Kafka now...");

                        ConsumerRecords<String, String> records =
                                consumer.poll(
                                        Duration.ofSeconds(pollSeconds)
                                );

                        LOGGER.warn(
                                "POLL COUNT = " + records.count()
                        );

                        for (ConsumerRecord<String, String> record : records) {

                            LOGGER.warn(
                                    "MESSAGE RECEIVED FROM KAFKA"
                            );

                            LOGGER.warn(
                                    "VALUE = " + record.value()
                            );

                            LOGGER.warn(
                                    "OFFSET = " + record.offset()
                            );

                            fireKafkaEvent(record);
                        }

                    } catch (Exception pollEx) {

                        LOGGER.error(
                                "POLL FAILED",
                                pollEx
                        );
                    }
                }

            } catch (Exception ex) {

                LOGGER.error(
                        "LISTENER THREAD FAILED",
                        ex
                );

            } finally {

                LOGGER.warn("Closing Kafka consumer");

                if (consumer != null) {

                    try {

                        consumer.close(
                                Duration.ofSeconds(5)
                        );

                    } catch (Exception ignore) {

                        LOGGER.error(
                                "Consumer close failed",
                                ignore
                        );
                    }
                }

                listenerRunning.set(false);

                LOGGER.warn("KAFKA THREAD STOPPED");
            }

        }, "kafka-listener-" + this.getName());

        listenerThread.setDaemon(true);

        listenerThread.start();

        LOGGER.warn("Listener thread launched");
    }

    private void stopBackgroundListener() {
        listenerRunning.set(false);
        if (listenerThread != null) {
            listenerThread.interrupt();
            try {
                listenerThread.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            listenerThread = null;
        }
    }

    private void fireKafkaEvent(
            ConsumerRecord<String, String> record
    ) {

        LOGGER.warn("fireKafkaEvent() ENTER");

        try {

            ValueCollection eventData =
                    new ValueCollection();

            LOGGER.warn("Building event payload");

            eventData.put(
                    "messageValue",
                    BaseTypes.ConvertToPrimitive(
                            record.value(),
                            BaseTypes.STRING
                    )
            );

            eventData.put(
                    "messageKey",
                    BaseTypes.ConvertToPrimitive(
                            record.key(),
                            BaseTypes.STRING
                    )
            );

            eventData.put(
                    "topic",
                    BaseTypes.ConvertToPrimitive(
                            record.topic(),
                            BaseTypes.STRING
                    )
            );

            eventData.put(
                    "partition",
                    BaseTypes.ConvertToPrimitive(
                            String.valueOf(record.partition()),
                            BaseTypes.STRING
                    )
            );

            eventData.put(
                    "offset",
                    BaseTypes.ConvertToPrimitive(
                            String.valueOf(record.offset()),
                            BaseTypes.STRING
                    )
            );

            eventData.put(
                    "timestamp",
                    new DatetimePrimitive(
                            new DateTime(record.timestamp())
                    )
            );

            LOGGER.warn(
                    "Getting EventDefinition..."
            );

            EventDefinition eventDefinition =
                    this.getInstanceEventDefinition(
                            "KafkaMessageReceived"
                    );

            if (eventDefinition == null) {

                LOGGER.error(
                        "EVENT DEFINITION IS NULL"
                );

                return;
            }

            LOGGER.warn(
                    "EventDefinition FOUND"
            );

            LOGGER.warn(
                    "FIRING EVENT NOW"
            );

            this.fireEvent(
                    eventDefinition,
                    new DateTime(),
                    eventData
            );

            LOGGER.warn(
                    "EVENT FIRED SUCCESSFULLY"
            );

        } catch (Exception e) {

            LOGGER.error(
                    "EVENT FIRING FAILED",
                    e
            );
        }
    }

    // Listener control services

    @ThingworxServiceDefinition(name = "startListening", description = "Start the background Kafka listener")
    @ThingworxServiceResult(name = "result", baseType = "STRING")
    public String startListening() throws Exception {
        if (listenerRunning.get()) return "Listener already running";
        startBackgroundListener();
        return "Listener started";
    }

    @ThingworxServiceDefinition(name = "stopListening", description = "Stop the background Kafka listener")
    @ThingworxServiceResult(name = "result", baseType = "STRING")
    public String stopListening() {
        stopBackgroundListener();
        return "Listener stopped";
    }

    @ThingworxServiceDefinition(name = "isListening", description = "Check if the background listener is active")
    @ThingworxServiceResult(name = "result", baseType = "BOOLEAN")
    public Boolean isListening() {
        return listenerRunning.get();
    }

    // Basic send and receive services

    @ThingworxServiceDefinition(
            name = "sendMessage",
            description = "Send Kafka Message"
    )
    @ThingworxServiceResult(
            name = "result",
            baseType = "STRING"
    )
    public String sendMessage(

            @ThingworxServiceParameter(
                    name = "Topic name",
                    baseType = "STRING"
            )
            String topic,

            @ThingworxServiceParameter(
                    name = "Message",
                    baseType = "STRING"
            )
            String message,

            @ThingworxServiceParameter(
                    name = "Message Key",
                    baseType = "STRING"
            )
            String key,

            @ThingworxServiceParameter(
                    name = "Partition",
                    baseType = "INTEGER"
            )
            Integer partition

    ) throws Exception {

        LOGGER.warn("sendMessage() called");

        LOGGER.warn("TOPIC = " + topic);
        LOGGER.warn("KEY = " + key);
        LOGGER.warn("PARTITION = " + partition);
        LOGGER.warn("MESSAGE = " + message);

        KafkaProducer<String, String> producer =
                new KafkaProducer<>(buildProducerProperties());

        ProducerRecord<String, String> record;

        // If partition explicitly specified
        if (partition != null && partition >= 0) {

            LOGGER.warn(
                    "Sending message to EXPLICIT partition = " + partition
            );

            record = new ProducerRecord<>(
                    topic,
                    partition,
                    key,
                    message
            );

        } else {

            // Default Kafka behavior
            LOGGER.warn(
                    "Sending message using KEY HASH partitioning"
            );

            record = new ProducerRecord<>(
                    topic,
                    key,
                    message
            );
        }

        producer.send(record);

        producer.flush();

        producer.close();

        LOGGER.info("Kafka message sent successfully");

        return "Message Sent";
    }

    @ThingworxServiceDefinition(name = "receiveMessages", description = "Receive Kafka Messages")
    @ThingworxServiceResult(name = "result", baseType = "INFOTABLE")
    public InfoTable receiveMessages(
            @ThingworxServiceParameter(name = "Topic name",              baseType = "STRING")        String topic,
            @ThingworxServiceParameter(name = "Message Table Datashape", baseType = "DATASHAPENAME") String dataShape,
            @ThingworxServiceParameter(name = "Maximum Messages Count",  baseType = "NUMBER")        Double maxItems,
            @ThingworxServiceParameter(name = "Consumer Group Name",     baseType = "STRING")        String group,
            @ThingworxServiceParameter(name = "Read From Beginning",     baseType = "BOOLEAN")       Boolean readFromBeginning
    ) throws Exception {

        if (maxItems == null) maxItems = 50.0;
        if (readFromBeginning == null) readFromBeginning = false;

        if (group == null || group.trim().isEmpty()) {
            group = (String) getConfigurationSetting("ConnectionInfo", "groupID");
        }
        if (group == null || group.trim().isEmpty()) {
            throw new Exception("Consumer group ID must be specified either as a parameter or in ConnectionInfo configuration.");
        }

        DataShape ds = (DataShape) EntityUtilities.findEntity(
                dataShape, RelationshipTypes.ThingworxRelationshipTypes.DataShape);
        if (ds == null) throw new Exception("Datashape not found: " + dataShape);

        InfoTable table = InfoTableInstanceFactory.createInfoTableFromDataShape(ds.getDataShape());

        Number timeoutConfig = (Number) getConfigurationSetting("ConnectionInfo", "timeout");
        long timeoutSeconds = (timeoutConfig != null) ? timeoutConfig.longValue() : 5L;

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(buildConsumerProperties(group));
        try {
            consumer.subscribe(Collections.singletonList(topic));

            if (readFromBeginning) {
                consumer.poll(Duration.ofMillis(500));
                consumer.seekToBeginning(consumer.assignment());
            }

            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(timeoutSeconds));
            int count = 0;

            for (ConsumerRecord<String, String> record : records) {
                if (count >= maxItems.intValue()) break;
                ValueCollection row = new ValueCollection();
                row.put("value",     BaseTypes.ConvertToPrimitive(record.value(),                     BaseTypes.STRING));
                row.put("key",       BaseTypes.ConvertToPrimitive(record.key(),                       BaseTypes.STRING));
                row.put("offset",    BaseTypes.ConvertToPrimitive(String.valueOf(record.offset()),     BaseTypes.STRING));
                row.put("partition", BaseTypes.ConvertToPrimitive(String.valueOf(record.partition()),  BaseTypes.STRING));
                table.addRow(row);
                count++;
            }
        } finally {
            consumer.close();
        }

        return table;
    }

    // Property builders

    private Properties buildProducerProperties() throws Exception {
        String serverName        = (String) getConfigurationSetting("ConnectionInfo", "serverName");
        String clientID          = (String) getConfigurationSetting("ConnectionInfo", "clientID");
        String username          = (String) getConfigurationSetting("ConnectionInfo", "username");
        String password          = (String) getConfigurationSetting("ConnectionInfo", "password");
        String securityProtocol  = (String) getConfigurationSetting("ConnectionInfo", "securityProtocol");
        String saslMechanism     = (String) getConfigurationSetting("ConnectionInfo", "saslMechanism");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,      serverName);
        props.put(ProducerConfig.CLIENT_ID_CONFIG,              clientID);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        if (username != null && !username.trim().isEmpty()) {
            props.put("security.protocol", securityProtocol);
            props.put("sasl.mechanism",    saslMechanism);
            props.put("sasl.jaas.config",
                    "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                            "username=\"" + username + "\" password=\"" + password + "\";");
        }
        return props;
    }

    private Properties buildConsumerProperties(String groupID) throws Exception {
        String serverName        = (String) getConfigurationSetting("ConnectionInfo", "serverName");
        String username          = (String) getConfigurationSetting("ConnectionInfo", "username");
        String password          = (String) getConfigurationSetting("ConnectionInfo", "password");
        String securityProtocol  = (String) getConfigurationSetting("ConnectionInfo", "securityProtocol");
        String saslMechanism     = (String) getConfigurationSetting("ConnectionInfo", "saslMechanism");

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,        serverName);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,                 groupID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,        "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,       "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG,  "1000");

        if (username != null && !username.trim().isEmpty()) {
            props.put("security.protocol", securityProtocol);
            props.put("sasl.mechanism",    saslMechanism);
            props.put("sasl.jaas.config",
                    "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                            "username=\"" + username + "\" password=\"" + password + "\";");
        }
        return props;
    }
}