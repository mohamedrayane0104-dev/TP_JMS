package ma.formations.jms;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Session;
import jakarta.jms.Topic;
import org.apache.activemq.ActiveMQConnectionFactory;

public class JmsTopicProducer {

    private final String destinationName;
    private final String brokerUrl;

    public JmsTopicProducer(String destinationName, String brokerUrl) {
        this.destinationName = destinationName;
        this.brokerUrl = brokerUrl;
    }

    public void send(Article article) throws JMSException {
        Connection connection = null;
        Session session = null;
        MessageProducer producer = null;

        try {
            ActiveMQConnectionFactory connectionFactory = new ActiveMQConnectionFactory(brokerUrl);
            connection = connectionFactory.createConnection();
            connection.start();

            session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Topic topic = session.createTopic(destinationName);

            producer = session.createProducer(topic);
            ObjectMessage message = session.createObjectMessage(article);
            producer.send(message);

            System.out.println("Message envoyé : " + article);
        } catch (JMSException e) {
            System.err.println("Erreur lors de l'envoi du message : " + e.getMessage());
            throw e;
        } finally {
            closeQuietly(producer);
            closeQuietly(session);
            closeQuietly(connection);
        }
    }

    private void closeQuietly(MessageProducer producer) {
        if (producer != null) {
            try {
                producer.close();
            } catch (JMSException ignored) {
                // ignore
            }
        }
    }

    private void closeQuietly(Session session) {
        if (session != null) {
            try {
                session.close();
            } catch (JMSException ignored) {
                // ignore
            }
        }
    }

    private void closeQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (JMSException ignored) {
                // ignore
            }
        }
    }
}
