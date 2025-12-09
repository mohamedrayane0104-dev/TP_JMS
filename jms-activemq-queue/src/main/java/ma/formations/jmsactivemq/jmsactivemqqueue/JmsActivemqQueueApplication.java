package ma.formations.jmsactivemq.jmsactivemqqueue;

import jakarta.jms.JMSException;
import ma.formations.jms.JmsQueueConsumer;
import ma.formations.jms.JmsQueueProducer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class JmsActivemqQueueApplication {

	public static void main(String[] args) {
		SpringApplication.run(JmsActivemqQueueApplication.class, args);

		String brokerUrl = "tcp://localhost:61616";
		String destinationName = "queue1";

		JmsQueueProducer producer = new JmsQueueProducer(destinationName, brokerUrl);
		JmsQueueConsumer consumer = new JmsQueueConsumer(destinationName, brokerUrl);

		try {
			producer.send("premier msg");
			consumer.receive();

			producer.send("deuxième msg");
			consumer.receive();

			producer.send("....");
			consumer.receive();

			producer.send("other message");
		} catch (JMSException e) {
			e.printStackTrace();
		}
	}

}
