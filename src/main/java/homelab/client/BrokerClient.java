package homelab.client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Interactive CLI client for connecting to the Message Broker.
 * Supports both publisher and subscriber modes.
 * Can resolve broker addresses via DNS server.
 */
public class BrokerClient {
	private String host;
	private int port;
	private final String dnsHost;
	private final int dnsPort;
	private final String brokerName;
	private Socket socket;
	private BufferedReader in;
	private PrintWriter out;
	private final AtomicBoolean connected = new AtomicBoolean(false);

	/**
	 * Creates a client that connects directly to a broker by host:port.
	 */
	public BrokerClient(String host, int port) {
		this.host = host;
		this.port = port;
		this.dnsHost = null;
		this.dnsPort = 0;
		this.brokerName = null;
	}

	/**
	 * Creates a client that resolves broker address via DNS.
	 */
	public BrokerClient(String dnsHost, int dnsPort, String brokerName) {
		this.host = null;
		this.port = 0;
		this.dnsHost = dnsHost;
		this.dnsPort = dnsPort;
		this.brokerName = brokerName;
	}

	/**
	 * Connects to the broker.
	 * If brokerName is set, resolves address via DNS first.
	 */
	public boolean connect() {
		// Resolve broker address via DNS if needed
		if (brokerName != null) {
			if (!resolveViaDNS()) {
				return false;
			}
		}

		try {
			socket = new Socket(host, port);
			in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
			out = new PrintWriter(socket.getOutputStream(), true);

			// Read greeting
			String greeting = in.readLine();
			if (greeting != null && greeting.startsWith("ok")) {
				connected.set(true);
				if (brokerName != null) {
					System.out.println("Connected to broker '" + brokerName + "' at " + host + ":" + port);
				} else {
					System.out.println("Connected to broker at " + host + ":" + port);
				}
				System.out.println("Greeting: " + greeting);
				return true;
			}
		} catch (IOException e) {
			System.err.println("Failed to connect: " + e.getMessage());
		}
		return false;
	}

	/**
	 * Resolves broker address via DNS server.
	 */
	private boolean resolveViaDNS() {
		System.out.println("Resolving broker '" + brokerName + "' via DNS at " + dnsHost + ":" + dnsPort + "...");
		try (Socket dnsSocket = new Socket(dnsHost, dnsPort);
				BufferedReader dnsIn = new BufferedReader(new InputStreamReader(dnsSocket.getInputStream()));
				PrintWriter dnsOut = new PrintWriter(dnsSocket.getOutputStream(), true)) {

			// Read DNS greeting
			String greeting = dnsIn.readLine();
			if (!"ok SDP".equals(greeting)) {
				System.err.println("Unexpected DNS greeting: " + greeting);
				return false;
			}

			// Resolve broker name
			dnsOut.println("resolve " + brokerName);
			String response = dnsIn.readLine();

			if (response == null || response.startsWith("error")) {
				System.err.println("DNS resolution failed: " + response);
				return false;
			}

			// Parse host:port
			String[] parts = response.split(":");
			if (parts.length != 2) {
				System.err.println("Invalid DNS response format: " + response);
				return false;
			}

			this.host = parts[0];
			this.port = Integer.parseInt(parts[1]);
			System.out.println("Resolved '" + brokerName + "' -> " + host + ":" + port);

			// Send exit to DNS
			dnsOut.println("exit");
			return true;

		} catch (IOException e) {
			System.err.println("DNS connection failed: " + e.getMessage());
			return false;
		} catch (NumberFormatException e) {
			System.err.println("Invalid port in DNS response");
			return false;
		}
	}

	/**
	 * Sends a command and prints the response.
	 */
	public String sendCommand(String command) {
		if (!connected.get()) {
			System.err.println("Not connected");
			return null;
		}
		try {
			out.println(command);
			String response = in.readLine();
			return response;
		} catch (IOException e) {
			System.err.println("Error: " + e.getMessage());
			return null;
		}
	}

	/**
	 * Starts interactive mode.
	 */
	public void interactive() {
		if (!connected.get()) {
			System.err.println("Not connected");
			return;
		}

		Scanner scanner = new Scanner(System.in);
		System.out.println("\n=== Broker Client Interactive Mode ===");
		System.out.println("Commands:");
		System.out.println("  exchange <type> <name>  - Declare an exchange (types: default, direct, fanout, topic)");
		System.out.println("  queue <name>            - Declare a queue");
		System.out.println("  bind <binding-key>      - Bind current queue to current exchange");
		System.out.println("  publish <key> <message> - Publish a message");
		System.out.println("  subscribe               - Subscribe to current queue (blocks until 'stop')");
		System.out.println("  exit                    - Disconnect and exit");
		System.out.println();

		while (connected.get()) {
			System.out.print("broker> ");
			if (!scanner.hasNextLine())
				break;

			String line = scanner.nextLine().trim();
			if (line.isEmpty())
				continue;

			String response = sendCommand(line);
			if (response != null) {
				System.out.println("< " + response);
			}

			if (line.equalsIgnoreCase("exit")) {
				break;
			}

			// Special handling for subscribe - keep reading messages
			if (line.equalsIgnoreCase("subscribe") && response != null && response.equals("ok")) {
				System.out.println("Subscribed. Messages will appear below. Type 'stop' to unsubscribe.");
				subscribeLoop(scanner);
			}
		}

		disconnect();
	}

	private void subscribeLoop(Scanner scanner) {
		// Start a thread to read messages from broker
		Thread messageReader = Thread.startVirtualThread(() -> {
			try {
				while (connected.get()) {
					if (in.ready()) {
						String message = in.readLine();
						if (message != null) {
							if (message.equals("ok")) {
								// Stop acknowledged
								break;
							}
							System.out.println("[MESSAGE] " + message);
						}
					}
					Thread.sleep(50);
				}
			} catch (IOException | InterruptedException e) {
				// Done
			}
		});

		// Wait for user to type 'stop'
		while (scanner.hasNextLine()) {
			String input = scanner.nextLine().trim();
			if (input.equalsIgnoreCase("stop")) {
				out.println("stop");
				break;
			}
		}

		try {
			messageReader.join(1000);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		System.out.println("Unsubscribed.");
	}

	/**
	 * Disconnects from the broker.
	 */
	public void disconnect() {
		connected.set(false);
		try {
			if (socket != null && !socket.isClosed()) {
				socket.close();
			}
		} catch (IOException e) {
			// Ignore
		}
		System.out.println("Disconnected.");
	}

	/**
	 * Publisher mode - quick way to publish messages.
	 */
	public void publisherMode(String exchangeType, String exchangeName, String queueName) {
		if (!connected.get())
			return;

		// Setup exchange and queue
		System.out.println(sendCommand("exchange " + exchangeType + " " + exchangeName));
		System.out.println(sendCommand("queue " + queueName));
		System.out.println(sendCommand("bind " + queueName));

		Scanner scanner = new Scanner(System.in);
		System.out.println("\n=== Publisher Mode ===");
		System.out.println("Format: <routing-key> <message>");
		System.out.println("Example: news.sports The game was amazing!");
		System.out.println("Type 'exit' to quit.\n");

		while (true) {
			System.out.print("publish> ");
			if (!scanner.hasNextLine())
				break;

			String line = scanner.nextLine().trim();
			if (line.equalsIgnoreCase("exit")) {
				sendCommand("exit");
				break;
			}
			if (line.isEmpty())
				continue;

			String response = sendCommand("publish " + line);
			System.out.println("< " + response);
		}

		disconnect();
	}

	/**
	 * Subscriber mode - quick way to receive messages.
	 */
	public void subscriberMode(String exchangeType, String exchangeName, String queueName, String bindingKey) {
		if (!connected.get())
			return;

		// Setup exchange and queue
		System.out.println(sendCommand("exchange " + exchangeType + " " + exchangeName));
		System.out.println(sendCommand("queue " + queueName));
		System.out.println(sendCommand("bind " + bindingKey));

		System.out.println("\n=== Subscriber Mode ===");
		System.out.println("Listening for messages on queue '" + queueName + "' with binding '" + bindingKey + "'");
		System.out.println("Press Ctrl+C to exit.\n");

		String response = sendCommand("subscribe");
		if (response != null && response.equals("ok")) {
			// Keep reading messages
			try {
				while (connected.get()) {
					String message = in.readLine();
					if (message != null) {
						System.out.println("[" + java.time.LocalTime.now().toString().substring(0, 8) + "] " + message);
					}
				}
			} catch (IOException e) {
				// Done
			}
		} else {
			System.err.println("Failed to subscribe: " + response);
		}

		disconnect();
	}

	/**
	 * Main entry point for standalone client.
	 */
	public static void main(String[] args) {
		String dnsHost = "127.0.0.1";
		int dnsPort = 10000;
		String brokerName = null;
		String directHost = null;
		int directPort = 0;
		String mode = "interactive";
		String exchangeType = "default";
		String exchangeName = "default";
		String queueName = "myqueue";
		String bindingKey = "myqueue";

		// Parse arguments
		for (String arg : args) {
			if (arg.startsWith("--dns-host=")) {
				dnsHost = arg.substring(11);
			} else if (arg.startsWith("--dns-port=")) {
				dnsPort = Integer.parseInt(arg.substring(11));
			} else if (arg.startsWith("--broker=")) {
				brokerName = arg.substring(9);
			} else if (arg.startsWith("--host=")) {
				directHost = arg.substring(7);
			} else if (arg.startsWith("--port=")) {
				directPort = Integer.parseInt(arg.substring(7));
			} else if (arg.startsWith("--mode=")) {
				mode = arg.substring(7);
			} else if (arg.startsWith("--exchange-type=")) {
				exchangeType = arg.substring(16);
			} else if (arg.startsWith("--exchange=")) {
				exchangeName = arg.substring(11);
			} else if (arg.startsWith("--queue=")) {
				queueName = arg.substring(8);
			} else if (arg.startsWith("--binding=")) {
				bindingKey = arg.substring(10);
			}
		}

		// Create client - either by name (DNS) or direct host:port
		BrokerClient client;
		if (brokerName != null) {
			client = new BrokerClient(dnsHost, dnsPort, brokerName);
		} else if (directHost != null) {
			client = new BrokerClient(directHost, directPort > 0 ? directPort : 20000);
		} else {
			System.err.println("Error: Must specify --broker=<name> or --host=<ip>");
			System.err.println("  --broker=broker1   Connect via DNS lookup");
			System.err.println("  --host=127.0.0.1   Connect directly");
			System.exit(1);
			return;
		}

		if (!client.connect()) {
			System.exit(1);
		}

		// Add shutdown hook
		Runtime.getRuntime().addShutdownHook(new Thread(client::disconnect));

		switch (mode) {
			case "publisher", "pub" -> client.publisherMode(exchangeType, exchangeName, queueName);
			case "subscriber", "sub" -> client.subscriberMode(exchangeType, exchangeName, queueName, bindingKey);
			default -> client.interactive();
		}
	}
}
