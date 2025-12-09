package ma.formations.jms;

import java.io.IOException;

import org.apache.activemq.ActiveMQConnectionFactory;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Session;
import jakarta.jms.Topic;

public class JmsTopicConsumer {

    private final String destinationName;
    private final String brockerUrl;

    public JmsTopicConsumer(String destinationName, String brockerUrl) {
        this.destinationName = destinationName;
        this.brockerUrl = brockerUrl;
    }

    public void receive() throws JMSException, IOException {
        System.setProperty("org.apache.activemq.SERIALIZABLE_PACKAGES", "*");

        ActiveMQConnectionFactory connectionFactory = new ActiveMQConnectionFactory(brockerUrl);
        connectionFactory.setTrustAllPackages(true);
        Connection connection = null;
        Session session = null;
        MessageConsumer subscriber1 = null;
        MessageConsumer subscriber2 = null;
        try {
            connection = connectionFactory.createConnection();
            connection.setClientID("142");
            connection.start();

            session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Topic topic = session.createTopic(destinationName);

            subscriber1 = session.createDurableSubscriber(topic, "subscriber1");
            subscriber2 = session.createDurableSubscriber(topic, "subscriber2");

            subscriber1.setMessageListener(createListener("subscriber1"));
            subscriber2.setMessageListener(createListener("subscriber2"));

            System.out.println("Consumer démarré, en attente de messages sur le topic '" + destinationName + "' via " + brockerUrl);
            System.out.println("Appuyez sur Entrée pour arrêter le consumer...");

            System.in.read();
        } finally {
            closeQuietly(subscriber1);
            closeQuietly(subscriber2);
            closeQuietly(session);
            closeQuietly(connection);
        }
    }

    private MessageListener createListener(String subscriberName) {
        return message -> {
            if (message instanceof ObjectMessage objectMessage) {
                try {
                    Article article = (Article) objectMessage.getObject();
                    System.out.println("Message reçu par " + subscriberName + " : " + article);
                } catch (JMSException e) {
                    System.err.println("Erreur lors de la réception par " + subscriberName + " : " + e.getMessage());
                }
            }
        };
    }

    private void closeQuietly(AutoCloseable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // ignore close exceptions
            }
        }
    }
}
