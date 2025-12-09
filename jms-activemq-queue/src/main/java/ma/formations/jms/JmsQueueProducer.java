package ma.formations.jms;

import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.apache.activemq.ActiveMQConnectionFactory;

public class JmsQueueProducer {

	private final String destinationName;
	private final String brokerUrl;

	public JmsQueueProducer(String destinationName, String brokerUrl) {
		this.destinationName = destinationName;
		this.brokerUrl = brokerUrl;
	}

	public void send(String message) throws JMSException {
		Connection connection = null;
		Session session = null;
		MessageProducer producer = null;

		try {
			ActiveMQConnectionFactory connectionFactory = new ActiveMQConnectionFactory(brokerUrl);
			connection = connectionFactory.createConnection();
			connection.start();

			session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
			Destination destination = session.createQueue(destinationName);

			producer = session.createProducer(destination);
			TextMessage textMessage = session.createTextMessage(message);
			producer.send(textMessage);

			System.out.println("Message envoyé : " + message);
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
