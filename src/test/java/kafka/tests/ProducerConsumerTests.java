
package kafka.tests;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.assertj.core.api.Assertions;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import codesmash.test_metadata.TestCase;
import kafka.base.BaseTest;
import kafka.consumer.KafkaMessageConsumer;
import kafka.model.KafkaMessage;
import kafka.producer.KafkaMessageProducer;
import kafka.testdata.ProducerConsumerTestData;
import kafka.utils.KafkaTestUtils;

public final class ProducerConsumerTests extends BaseTest {

	private String topic, key;
	private int partitions, timeout;
	private KafkaMessageConsumer consumer;
	private KafkaMessageProducer producer;
	
	@BeforeMethod(alwaysRun = true)
	public void testSetup() throws Exception
	{
		// Init 
		topic = "test-topic-" + UUID.randomUUID(); // generate unique topic to avoid conflicts with prev created topics
		key = "key"+ UUID.randomUUID();
		timeout = 5; partitions=1;
		consumer = new KafkaMessageConsumer(adressOfTheKafkaServer,"test-group-1" + UUID.randomUUID());
		producer = new KafkaMessageProducer(adressOfTheKafkaServer);
		
		// Establish connection and create topic
		KafkaTestUtils.createTopic(adressOfTheKafkaServer, topic, partitions, (short) 1);
		
		// Subscribe to the topic
		consumer.subscribe(topic);
		
		// Trigger consumer group assignment
		consumer.poll(Duration.ofSeconds(1));
	}
	
	
	@Test(groups = { "Functional"}, dataProvider = "validMessages", dataProviderClass = ProducerConsumerTestData.class,
		description = "Verifies that Kafka preserves message payload content during delivery.")
	@TestCase(id = "TC_KAFKA_002", name = "Check message payload integrity")
	public void checkContentMatching(String firstPayload, String secondPayload) {
		 
	    // Send data to Kafka
	    producer.send(topic, key, firstPayload);
	    producer.send(topic, key, secondPayload);

	    // Collect messages for 5 seconds
	    List<KafkaMessage> messages =KafkaTestUtils.readAllMessages(consumer, timeout);

	    // Display received messages
	    //messages.forEach(System.out::println);

	    // Verify messages
	    Assertions.assertThat(messages).extracting(KafkaMessage::getValue).contains(firstPayload, secondPayload);
	    
	}
	

	@Test(groups = { "Functional"}, dataProvider = "validKeys", dataProviderClass = ProducerConsumerTestData.class,
		description = "Verifies that Kafka preserves message keys during message delivery.")
	@TestCase(id = "TC_KAFKA_003", name = "Check message Key preservation")
	public void checkKeyMatching(String key, String key2) {
		
	    // Send data to Kafka
	    producer.send(topic, key, null);
	    producer.send(topic, key2, null);

	    // Collect messages for 5 seconds
	    List<KafkaMessage> messages =KafkaTestUtils.readAllMessages(consumer, timeout);

	    // Display received messages
	    //messages.forEach(System.out::println);

	    // Verify messages
	    Assertions.assertThat(messages).extracting(KafkaMessage::getKey).contains(key, key2);
	}
	
	
	@Test(groups = { "Functional"}, dataProvider = "messageOrdering", dataProviderClass = ProducerConsumerTestData.class,
		description = "Verifies that Kafka maintains message ordering within a single partition.")
	@TestCase(id = "TC_KAFKA_004", name = "Check message ordering within a partition")
	public void checkMessageOrdering(String payload1, String payload2, String payload3) {

	    // Send messages
	    producer.send(topic, key, payload1);
	    producer.send(topic, key, payload2);
	    producer.send(topic, key, payload3);

	    // Collect messages
	    List<KafkaMessage> messages =KafkaTestUtils.readAllMessages(consumer, timeout);

	    // Display messages
	   // messages.forEach(System.out::println);

	    // Assert - Verify ordering
	    Assertions.assertThat(messages).extracting(KafkaMessage::getValue).containsExactly(payload1, payload2, payload3);
	}
	
	@Test(groups = {"Functional"},dataProvider = "nullKeys", dataProviderClass = ProducerConsumerTestData.class,
			description = "Verifies that Kafka can successfully deliver messages with null keys.")
	@TestCase(id = "TC_KAFKA_005", name = "Check message delivery with null keys")
	public void checkNullKeyMessage(String payload1, String payload2) {

	    // Send messages with null keys
	    producer.send(topic, null, payload1);
	    producer.send(topic, null, payload2);

	    // Collect messages
	    List<KafkaMessage> messages = KafkaTestUtils.readAllMessages(consumer, timeout);

	    // Display messages
	    //messages.forEach(System.out::println);

	    // Assert - Verify null keys
	    Assertions.assertThat(messages).extracting(KafkaMessage::getKey).containsOnlyNulls();

	    // Assert - Verify payloads
	    Assertions.assertThat(messages).extracting(KafkaMessage::getValue).containsExactly(payload1, payload2);
	}
	
	
	@AfterMethod(alwaysRun = true)
	public void testCleanup() throws Exception
	{
		// Re-alocate memory back
		topic = null;
		key = null;

		// Close resources
		consumer.close();
		producer.close();
	}
}
