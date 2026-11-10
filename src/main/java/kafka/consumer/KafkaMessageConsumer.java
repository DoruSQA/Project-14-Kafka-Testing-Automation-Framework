
package kafka.consumer;

import kafka.config.ConsumerConfig;
import kafka.model.KafkaMessage;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;


import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

public class KafkaMessageConsumer implements AutoCloseable {

	private final KafkaConsumer<String, String> consumer;

	public KafkaMessageConsumer(String serverAdress, String groupId) {

		this.consumer = new KafkaConsumer<>(ConsumerConfig.getProperties(serverAdress, groupId));
	}

	public void subscribe(String topic) {
		consumer.subscribe(List.of(topic));
	}

	public List<KafkaMessage> poll(Duration timeout) {

		ConsumerRecords<String, String> records = consumer.poll(timeout);

		List<KafkaMessage> messages = new ArrayList<>();

		for (ConsumerRecord<String, String> record : records) {

			messages.add(new KafkaMessage(record.topic(), record.key(), record.value(), record.partition(),
					record.offset()));
		}

		return messages;
	}

	@Override
	public void close() {
		consumer.close();
	}
}
