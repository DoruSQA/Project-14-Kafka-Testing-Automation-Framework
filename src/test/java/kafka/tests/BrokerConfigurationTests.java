
package kafka.tests;

import java.util.Collection;
import java.util.Properties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.Node;
import org.assertj.core.api.Assertions;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import codesmash.test_metadata.TestCase;
import kafka.base.BaseTest;


public final class BrokerConfigurationTests extends BaseTest {

	private Properties properties;
	private AdminClient adminClient;
	private static Logger logger = LoggerFactory.getLogger(BrokerConfigurationTests.class);
	 
	@BeforeMethod(alwaysRun = true)
	public void testSetup() {

		logger.info("Initializing Kafka AdminClient...");
		
		// Initialize Kafka AdminClient properties
		properties = new Properties();

		// Set the address of the Kafka server
		properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, adressOfTheKafkaServer);

		// AdminClient: Administrative functions (create topics, delete topics, describe cluster, retrieve available brokers, etc.)
		// Establish connection to the Kafka cluster from Docker
		adminClient = AdminClient.create(properties);
		
		logger.info("Kafka AdminClient initialized successfully.");
	}

	@Test(groups = {"Smoke" }, description = "Verifies Kafka cluster connectivity and ensures that at least one broker is available.")
	@TestCase(id = "TC_KAFKA_001", name = "Check Kafka broker availability")
	public void checkKafkaBrokerAvailability() throws Exception {

	//	logger.info("Starting test: Verify Kafka Broker Availability");
		
		// Node = one Kafka server from the Kafka cluster (group)
		Collection<Node> nodes = adminClient.describeCluster().nodes().get();

		// Verify that at least one broker is available
		Assertions.assertThat(nodes).as("Kafka cluster should contain at least one available broker").isNotEmpty();
		System.out.println("Kafka cluster is available. You can proceed with further testing.");
		
	//	logger.info("Kafka broker availability verified successfully. Brokers found: {}", nodes.size());
	}

	@AfterMethod(alwaysRun = true)
	public void testCleanup() {

		// Close resources
		if (adminClient != null) {
			adminClient.close();
			logger.debug("Kafka AdminClient connection closed.");
		}
		// Clear test properties
		properties = null;
	}
}
