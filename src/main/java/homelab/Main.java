package homelab;

import homelab.broker.Broker;
import homelab.client.AdminClient;
import homelab.client.BrokerClient;
import homelab.config.BrokerConfig;
import homelab.config.DNSServerConfig;
import homelab.config.MonitoringServerConfig;
import homelab.dns.DNSServer;
import homelab.monitoring.MonitoringServer;

/**
 * Main entry point for the Message Broker system.
 * Supports running individual components or the full stack.
 *
 * <p>
 * Usage:
 * </p>
 * 
 * <pre>
 *   java -jar message-broker.jar [component] [options]
 *
 *   Components:
 *     dns        - Start DNS server only
 *     broker     - Start message broker only
 *     monitoring - Start monitoring server only
 *     all        - Start all components (default)
 *
 *   Options:
 *     --dns-port=PORT         DNS server port (default: 10000)
 *     --broker-port=PORT      Broker server port (default: 20000)
 *     --monitoring-port=PORT  Monitoring server port (default: 12000)
 *     --election=TYPE         Election algorithm: ring, bully, raft, none (default: none)
 *     --id=ID                 Broker election ID (default: 1)
 *     --peers=PEERS           Comma-separated peer list (host:port,host:port)
 * </pre>
 */
public class Main {

	public static void main(String[] args) {
		String component = args.length > 0 ? args[0].toLowerCase() : "all";

		// Parse server options
		int dnsPort = getIntOption(args, "--dns-port", 10000);
		int brokerPort = getIntOption(args, "--broker-port", 20000);
		int monitoringPort = getIntOption(args, "--monitoring-port", 12000);
		int adminPort = getIntOption(args, "--admin-port", 12001);
		String electionType = getStringOption(args, "--election", "none");
		int electionId = getIntOption(args, "--id", 1);
		String peers = getStringOption(args, "--peers", "");
		String brokerName = getStringOption(args, "--name", null);

		// Parse client options
		String dnsHost = getStringOption(args, "--dns-host", "127.0.0.1");
		String monitoringHost = getStringOption(args, "--monitoring-host", "127.0.0.1");
		String targetBroker = getStringOption(args, "--broker", null);
		String exchangeType = getStringOption(args, "--exchange-type", "default");
		String exchangeName = getStringOption(args, "--exchange", "default");
		String queueName = getStringOption(args, "--queue", "messages");
		String bindingKey = getStringOption(args, "--binding", "messages");

		switch (component) {
			case "dns" -> runDNS(dnsPort);
			case "broker" ->
				runBroker(brokerName, brokerPort, dnsHost, dnsPort, monitoringHost, monitoringPort, electionType,
						electionId, peers);
			case "monitoring" -> runMonitoring(monitoringPort, adminPort);
			case "all" -> runAll(dnsPort, brokerPort, monitoringPort, adminPort, electionType, electionId, peers);
			case "client" -> runClient(dnsHost, dnsPort, targetBroker);
			case "pub", "publisher" ->
				runPublisher(dnsHost, dnsPort, targetBroker, exchangeType, exchangeName, queueName);
			case "sub", "subscriber" ->
				runSubscriber(dnsHost, dnsPort, targetBroker, exchangeType, exchangeName, queueName, bindingKey);
			case "admin" -> runAdmin(monitoringHost, adminPort);
			case "help", "-h", "--help" -> printHelp();
			default -> {
				System.err.println("Unknown component: " + component);
				printHelp();
				System.exit(1);
			}
		}
	}

	private static void runDNS(int port) {
		System.out.println("Starting DNS server on port " + port + "...");
		DNSServer dns = new DNSServer(new DNSServerConfig(port));
		addShutdownHook(dns::shutdown, "DNS");
		dns.run();
	}

	private static void runBroker(String name, int port, String dnsHost, int dnsPort, String monitoringHost,
			int monitoringPort,
			String electionType, int electionId, String peers) {
		// Generate broker name if not provided
		String brokerName = name != null ? name : "broker" + electionId;
		System.out.println("Starting Broker '" + brokerName + "' on port " + port + "...");
		BrokerConfig config = BrokerConfig.builder()
				.host("127.0.0.1")
				.port(port)
				.domain(brokerName)
				.dnsHost(dnsHost)
				.dnsPort(dnsPort)
				.monitoringHost(monitoringHost)
				.monitoringPort(monitoringPort)
				.electionType(electionType)
				.electionId(electionId)
				.electionPort(30000 + electionId)
				.peersFromString(peers)
				.build();

		Broker broker = new Broker(config);
		addShutdownHook(broker::shutdown, "Broker");
		broker.run();
	}

	private static void runMonitoring(int port, int adminPort) {
		System.out.println("Starting Monitoring server...");
		System.out.println("  UDP data port:  " + port);
		System.out.println("  TCP admin port: " + adminPort);
		MonitoringServer monitoring = new MonitoringServer(new MonitoringServerConfig(port, adminPort));
		addShutdownHook(monitoring::shutdown, "Monitoring");
		monitoring.run();
	}

	private static void runAll(int dnsPort, int brokerPort, int monitoringPort, int adminPort,
			String electionType, int electionId, String peers) {
		System.out.println("Starting full Message Broker stack...");
		System.out.println("  DNS Server:        port " + dnsPort);
		System.out.println("  Monitoring Server: UDP " + monitoringPort + ", Admin " + adminPort);
		System.out.println("  Broker:            port " + brokerPort);
		System.out.println();

		// Start DNS server in a virtual thread
		DNSServer dns = new DNSServer(new DNSServerConfig(dnsPort));
		Thread dnsThread = Thread.startVirtualThread(dns);

		// Give DNS time to start
		sleep(500);

		// Start Monitoring server in a virtual thread
		MonitoringServer monitoring = new MonitoringServer(new MonitoringServerConfig(monitoringPort, adminPort));
		Thread monitoringThread = Thread.startVirtualThread(monitoring);

		// Give monitoring time to start
		sleep(500);

		// Start Broker (runs on main thread)
		BrokerConfig config = BrokerConfig.builder()
				.host("127.0.0.1")
				.port(brokerPort)
				.domain("broker")
				.dnsHost("127.0.0.1")
				.dnsPort(dnsPort)
				.monitoringHost("127.0.0.1")
				.monitoringPort(monitoringPort)
				.electionType(electionType)
				.electionId(electionId)
				.electionPort(30000 + electionId)
				.peersFromString(peers)
				.build();

		Broker broker = new Broker(config);

		// Add shutdown hooks
		Runtime.getRuntime().addShutdownHook(new Thread(() -> {
			System.out.println("\nShutting down...");
			broker.shutdown();
			monitoring.shutdown();
			dns.shutdown();
			System.out.println("All components stopped.");
		}));

		System.out.println("All components started. Press Ctrl+C to stop.");
		broker.run();
	}

	private static void addShutdownHook(Runnable shutdownAction, String name) {
		Runtime.getRuntime().addShutdownHook(new Thread(() -> {
			System.out.println("\nShutting down " + name + "...");
			shutdownAction.run();
			System.out.println(name + " stopped.");
		}));
	}

	private static void sleep(long millis) {
		try {
			Thread.sleep(millis);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	private static int getIntOption(String[] args, String name, int defaultValue) {
		for (String arg : args) {
			if (arg.startsWith(name + "=")) {
				try {
					return Integer.parseInt(arg.substring(name.length() + 1));
				} catch (NumberFormatException e) {
					System.err.println("Invalid value for " + name + ": " + arg);
				}
			}
		}
		return defaultValue;
	}

	private static String getStringOption(String[] args, String name, String defaultValue) {
		for (String arg : args) {
			if (arg.startsWith(name + "=")) {
				return arg.substring(name.length() + 1);
			}
		}
		return defaultValue;
	}

	private static void printHelp() {
		System.out.println("""
				Message Broker - A distributed message broker system

				Usage: java -jar message-broker.jar [component] [options]

				Server Components:
				  dns        - Start DNS server only
				  broker     - Start message broker only
				  monitoring - Start monitoring server only
				  all        - Start all components (default)

				Client Components:
				  client     - Interactive client mode
				  pub        - Publisher mode (send messages)
				  sub        - Subscriber mode (receive messages)
				  admin      - Admin client (view statistics and live activity)

				Server Options:
				  --name=NAME            Broker name for DNS registration (default: broker<id>)
				  --dns-port=PORT        DNS server port (default: 10000)
				  --broker-port=PORT     Broker server port (default: 20000)
				  --monitoring-port=PORT Monitoring UDP port (default: 12000)
				  --admin-port=PORT      Monitoring admin TCP port (default: 12001)
				  --election=TYPE        Election algorithm: ring, bully, raft, none (default: none)
				  --id=ID                Broker election ID (default: 1)
				  --peers=PEERS          Comma-separated peer list (host:electionPort:id,...)

				Client Options:
				  --broker=NAME          Broker name to connect to (resolved via DNS)
				  --dns-host=HOST        DNS server host (default: 127.0.0.1)
				  --dns-port=PORT        DNS server port (default: 10000)
				  --monitoring-host=HOST Monitoring server host for admin (default: 127.0.0.1)
				  --admin-port=PORT      Monitoring admin port (default: 12001)
				  --exchange-type=TYPE   Exchange type: default, direct, fanout, topic
				  --exchange=NAME        Exchange name (default: default)
				  --queue=NAME           Queue name (default: messages)
				  --binding=KEY          Binding/routing key (default: messages)

				Interactive Client Commands (SMQP Protocol):
				  exchange <type> <name>    - Declare an exchange
				                              Types: default, direct, fanout, topic
				  queue <name>              - Declare a queue (auto-binds to default exchange)
				  bind <binding-key>        - Bind current queue to current exchange with key
				  publish <key> <message>   - Publish message with routing key
				  subscribe                 - Subscribe to current queue (blocks, type 'stop' to end)
				  exit                      - Disconnect from broker

				Admin Commands:
				  stats          - Show statistics for all brokers
				  stats <name>   - Show statistics for specific broker
				  brokers        - List all known brokers
				  total          - Show total message count
				  live           - Stream live broker activity (type 'stop' to end)
				  reset          - Reset all statistics
				  exit           - Disconnect from monitoring server

				Exchange Types:
				  default - Routes to queue matching routing key exactly
				  direct  - Routes to queues bound with exact matching key
				  fanout  - Routes to all bound queues (ignores routing key)
				  topic   - Routes using pattern matching (*, #)

				Examples:
				  # Start DNS server
				  java -jar message-broker.jar dns

				  # Start broker named 'alpha'
				  java -jar message-broker.jar broker --name=alpha --broker-port=20001 --id=1

				  # Connect subscriber to broker 'alpha' via DNS
				  java -jar message-broker.jar sub --broker=alpha --queue=chat

				  # Connect publisher to broker 'alpha' via DNS
				  java -jar message-broker.jar pub --broker=alpha --queue=chat

				  # Interactive client session example:
				  #   broker> exchange direct logs
				  #   broker> queue error-logs
				  #   broker> bind error
				  #   broker> subscribe
				  #   (in another client)
				  #   broker> exchange direct logs
				  #   broker> queue error-logs
				  #   broker> publish error Something went wrong!

				  # Full cluster example (6 terminals):
				  #   Terminal 1: dns
				  #   Terminal 2: monitoring
				  #   Terminal 3: broker --name=alpha --id=1
				  #   Terminal 4: broker --name=beta --id=2 --broker-port=20002
				  #   Terminal 5: sub --broker=alpha --queue=chat
				  #   Terminal 6: pub --broker=alpha --queue=chat

				  # Admin client (monitor live activity):
				  java -jar message-broker.jar admin
				""");
	}

	private static void runClient(String dnsHost, int dnsPort, String brokerName) {
		if (brokerName == null) {
			System.err.println("Error: --broker=<name> is required");
			System.err.println("Example: java -jar message-broker.jar client --broker=alpha");
			System.exit(1);
			return;
		}
		System.out.println("Starting interactive client...");
		BrokerClient client = new BrokerClient(dnsHost, dnsPort, brokerName);
		if (client.connect()) {
			Runtime.getRuntime().addShutdownHook(new Thread(client::disconnect));
			client.interactive();
		} else {
			System.exit(1);
		}
	}

	private static void runPublisher(String dnsHost, int dnsPort, String brokerName, String exchangeType,
			String exchangeName,
			String queueName) {
		if (brokerName == null) {
			System.err.println("Error: --broker=<name> is required");
			System.err.println("Example: java -jar message-broker.jar pub --broker=alpha --queue=chat");
			System.exit(1);
			return;
		}
		System.out.println("Starting publisher...");
		BrokerClient client = new BrokerClient(dnsHost, dnsPort, brokerName);
		if (client.connect()) {
			Runtime.getRuntime().addShutdownHook(new Thread(client::disconnect));
			client.publisherMode(exchangeType, exchangeName, queueName);
		} else {
			System.exit(1);
		}
	}

	private static void runSubscriber(String dnsHost, int dnsPort, String brokerName, String exchangeType,
			String exchangeName, String queueName,
			String bindingKey) {
		if (brokerName == null) {
			System.err.println("Error: --broker=<name> is required");
			System.err.println("Example: java -jar message-broker.jar sub --broker=alpha --queue=chat");
			System.exit(1);
			return;
		}
		System.out.println("Starting subscriber...");
		BrokerClient client = new BrokerClient(dnsHost, dnsPort, brokerName);
		if (client.connect()) {
			Runtime.getRuntime().addShutdownHook(new Thread(client::disconnect));
			client.subscriberMode(exchangeType, exchangeName, queueName, bindingKey);
		} else {
			System.exit(1);
		}
	}

	private static void runAdmin(String monitoringHost, int adminPort) {
		System.out.println("Starting admin client...");
		AdminClient client = new AdminClient(monitoringHost, adminPort);
		if (client.connect()) {
			Runtime.getRuntime().addShutdownHook(new Thread(client::disconnect));
			client.interactive();
		} else {
			System.exit(1);
		}
	}
}
