package kafka.testdata;

import java.util.UUID;

import org.testng.annotations.DataProvider;

public class ProducerConsumerTestData {

	@DataProvider(name = "validMessages")
	public Object[][] validMessages() {

		String firstPayload = """
				{
				    "eventType": "PRODUCT_CREATED",
				    "productId": "product-123",
				    "name": "Laptop Lenovo",
				    "price": 4500.00
				}
				""";

		String secondPayload = """
				{
				    "eventType": "PRODUCT_CREATED",
				    "productId": "product-124",
				    "name": "Laptop Asus",
				    "price": 3500.00
				}
				""";

		return new Object[][] { { firstPayload, secondPayload } };
	}

	
	@DataProvider(name = "validKeys")
	public Object[][] validKeys() {

		String key = "key"+ UUID.randomUUID();
		String key2 = "key"+ UUID.randomUUID();

		return new Object[][] { { key, key2 } };
	}
	
	@DataProvider(name = "messageOrdering")
	public Object[][] messageOrdering() {

	    // Arrange
	    String payload1 = "ORDER_CREATED";
	    String payload2 = "ORDER_PROCESSING";
	    String payload3 = "ORDER_COMPLETED";

		return new Object[][] { { payload1, payload2,payload3  } };
	}
	
	@DataProvider(name = "nullKeys")
	public Object[][] nullKeys() {

	    // Arrange
	    String payload1 = "PRODUCT_CREATED";
	    String payload2 = "PRODUCT_UPDATED";

		return new Object[][] { { payload1, payload2} };
	}
}
