package kafka.producer;

import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import kafka.config.ProducerConfig;

public class KafkaMessageProducer implements AutoCloseable {

	private final KafkaProducer<String, String> producer;

	public KafkaMessageProducer(String serverAdress) {

		this.producer = new KafkaProducer<>(ProducerConfig.getProperties(serverAdress));
	}

	public RecordMetadata send(String topic, String key, String value) {

		ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);

		try {
			return producer.send(record).get(10, TimeUnit.SECONDS);
		}catch (Exception e)
		{
			throw new RuntimeException("Error sending the message to Kafka: " + e.getMessage());
		}
	}

	@Override
	public void close() {
		producer.close();
	}
}
