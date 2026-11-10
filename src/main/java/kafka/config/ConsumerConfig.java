package kafka.config;

import java.util.Properties;

public class ConsumerConfig {

	public static Properties getProperties(String bootstrapServers, String groupId) {

		Properties properties = new Properties();

		properties.put("bootstrap.servers", bootstrapServers);
		properties.put("group.id", groupId);

		properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

		properties.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

		properties.put("auto.offset.reset", "earliest");
		properties.put("enable.auto.commit", false);

		return properties;
	}
}
