package ma.formations.jmsactivemq.jmsactivemqtopicconsumer;

import java.io.IOException;

import jakarta.jms.JMSException;
import ma.formations.jms.IConstants;
import ma.formations.jms.JmsTopicConsumer;

public class JmsActivemqTopicConsumerApplication {

    public static void main(String[] args) {
        JmsTopicConsumer consumer = new JmsTopicConsumer(IConstants.TOPIC_NAME, IConstants.BROCKER_URL);
        try {
            consumer.receive();
        } catch (JMSException | IOException e) {
            e.printStackTrace();
        }
    }
}
