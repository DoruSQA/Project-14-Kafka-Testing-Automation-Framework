package kafka.config;

import java.util.Properties;

public class ProducerConfig {

	public static Properties getProperties(String bootstrapServers) {

		Properties properties = new Properties();

		properties.put("bootstrap.servers", bootstrapServers);

		properties.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");

		properties.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

		properties.put("acks", "all");
		properties.put("retries", 3);
		properties.put("enable.idempotence", true);

		return properties;
	}
}