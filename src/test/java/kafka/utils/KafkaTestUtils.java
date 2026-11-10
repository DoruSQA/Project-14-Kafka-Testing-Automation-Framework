package kafka.utils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;

import kafka.consumer.KafkaMessageConsumer;
import kafka.model.KafkaMessage;

public class KafkaTestUtils {

	public static void createTopic(String bootstrapServers, String topicName, int partitions, short replicationFactor)
			throws Exception {

		Properties properties = new Properties();

		properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

		try (AdminClient adminClient = AdminClient.create(properties)) {

			NewTopic topic = new NewTopic(topicName, partitions, replicationFactor);

			adminClient.createTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
		}
	}

	public static List<KafkaMessage> readAllMessages(KafkaMessageConsumer consumer, int durationSeconds) {

		List<KafkaMessage> receivedMessages = new ArrayList<>();

		long endTime = System.currentTimeMillis() + durationSeconds * 1000L;

		while (System.currentTimeMillis() < endTime) {

			List<KafkaMessage> messages = consumer.poll(Duration.ofMillis(500));

			receivedMessages.addAll(messages);
		}

		return receivedMessages;
	}
}
