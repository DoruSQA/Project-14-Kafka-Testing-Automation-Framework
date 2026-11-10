
package kafka.model;

public class KafkaMessage {

    @Override
	public String toString() {
		return "KafkaMessage [topic=" + topic + ", key=" + key + ", value=" + value + ", partition=" + partition
				+ ", offset=" + offset + "]";
	}

	private String topic;
    private String key;
    private String value;
    private int partition;
    private long offset;

    // Constructor
    public KafkaMessage(
            String topic,
            String key,
            String value,
            int partition,
            long offset) {

        this.topic = topic;
        this.key = key;
        this.value = value;
        this.partition = partition;
        this.offset = offset;
    }

    // Getters and Setters
    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public String getValue() {
        return value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    public int getPartition() {
        return partition;
    }

    public void setPartition(int partition) {
        this.partition = partition;
    }

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }
}
