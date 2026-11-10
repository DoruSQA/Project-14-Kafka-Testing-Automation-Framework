package kafka.base;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testng.annotations.AfterSuite;
import org.testng.annotations.BeforeSuite;

public abstract class BaseTest {

    private Logger logger = LoggerFactory.getLogger(BaseTest.class);

    private static KafkaContainer kafkaContainer;
    protected static String adressOfTheKafkaServer;

    @BeforeSuite(alwaysRun = true)
    public void setUpSuite() {

        logger.info("Starting Kafka Testcontainers infrastructure...");

        try {
            // Initialize Kafka container
            kafkaContainer = new KafkaContainer("apache/kafka:4.1.0");

            // Start Kafka
            kafkaContainer.start();

            // Get bootstrap servers
            adressOfTheKafkaServer = kafkaContainer.getBootstrapServers();

            logger.info("Kafka container started successfully.");
            logger.info("Kafka bootstrap servers: {}", adressOfTheKafkaServer);

        } catch (Exception e) {
            logger.error("Failed to start Kafka container.", e);
            throw e;
        }
    }

    @AfterSuite(alwaysRun = true)
    public void tearDownSuite() {

        if (kafkaContainer != null && kafkaContainer.isRunning()) {

            logger.info("Stopping Kafka container...");

            kafkaContainer.stop();

            logger.info("Kafka container stopped successfully.");
        }
    }
}