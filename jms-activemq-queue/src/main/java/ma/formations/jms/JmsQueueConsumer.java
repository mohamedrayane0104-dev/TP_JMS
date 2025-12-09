package ma.formations.jms;

import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.apache.activemq.ActiveMQConnectionFactory;

public class JmsQueueConsumer {

	private final String destinationName;
	private final String brokerUrl;

	public JmsQueueConsumer(String destinationName, String brokerUrl) {
		this.destinationName = destinationName;
		this.brokerUrl = brokerUrl;
	}

	public void receive() throws JMSException {
		Connection connection = null;
		Session session = null;
		MessageConsumer consumer = null;

		try {
			ActiveMQConnectionFactory connectionFactory = new ActiveMQConnectionFactory(brokerUrl);
			connection = connectionFactory.createConnection();
			connection.start();

			session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
			Destination destination = session.createQueue(destinationName);

			consumer = session.createConsumer(destination);
			Message message = consumer.receive(1000);

			if (message instanceof TextMessage textMessage) {
				System.out.println("Message reçu : " + textMessage.getText());
			} else {
				System.out.println("Aucun message reçu");
			}
		} catch (JMSException e) {
			System.err.println("Erreur lors de la réception du message : " + e.getMessage());
			throw e;
		} finally {
			closeQuietly(consumer);
			closeQuietly(session);
			closeQuietly(connection);
		}
	}

	private void closeQuietly(MessageConsumer consumer) {
		if (consumer != null) {
			try {
				consumer.close();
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
