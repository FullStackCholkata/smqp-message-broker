package homelab.monitoring;

import homelab.ComponentFactory;
import homelab.config.MonitoringServerConfig;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class MonitoringServer implements IMonitoringServer {

	private final MonitoringServerConfig config;
	private DatagramSocket udpSocket;
	private ServerSocket adminSocket;
	private final ExecutorService executorService;
	private volatile boolean running;

	// Statistics: brokerName -> (routingKey -> count)
	private final ConcurrentHashMap<String, ConcurrentHashMap<String, AtomicInteger>> statistics = new ConcurrentHashMap<>();

	// Total message count per broker
	private final ConcurrentHashMap<String, AtomicInteger> brokerMessageCounts = new ConcurrentHashMap<>();

	// Total message count
	private final AtomicInteger totalMessages = new AtomicInteger(0);

	// Connected admin clients for live streaming
	private final Set<PrintWriter> liveClients = new CopyOnWriteArraySet<>();

	private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ofPattern("HH:mm:ss");

	public MonitoringServer(MonitoringServerConfig config) {
		this.config = config;
		this.running = false;
		this.executorService = Executors.newVirtualThreadPerTaskExecutor();
	}

	@Override
	public void run() {
		running = true;

		// Start UDP listener for broker data
		executorService.submit(this::runUdpListener);

		// Start TCP server for admin clients
		runAdminServer();
	}

	private void runUdpListener() {
		try {
			udpSocket = new DatagramSocket(config.monitoringPort());
			System.out.println("Monitoring UDP listener on port " + config.monitoringPort());
			byte[] buffer = new byte[1024];

			while (running) {
				DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
				try {
					udpSocket.receive(packet);

					String message = new String(packet.getData(), 0, packet.getLength()).trim();
					processMessage(message);
				} catch (SocketException e) {
					if (running) {
						System.err.println("error receiving UDP packet: " + e.getMessage());
					}
				} catch (IOException e) {
					if (running) {
						System.err.println("error receiving UDP packet: " + e.getMessage());
					}
				}
			}
		} catch (SocketException e) {
			System.err.println("error creating UDP socket: " + e.getMessage());
		}
	}

	private void runAdminServer() {
		try {
			adminSocket = new ServerSocket(config.adminPort());
			System.out.println("Monitoring admin server on port " + config.adminPort());

			while (running) {
				try {
					Socket clientSocket = adminSocket.accept();
					executorService.submit(() -> handleAdminClient(clientSocket));
				} catch (SocketException e) {
					if (running) {
						System.err.println("error accepting admin connection: " + e.getMessage());
					}
				}
			}
		} catch (IOException e) {
			System.err.println("error creating admin socket: " + e.getMessage());
		}
	}

	private void handleAdminClient(Socket socket) {
		try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
				PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

			out.println("ok MONITOR");

			String line;
			while ((line = in.readLine()) != null) {
				String trimmed = line.trim().toLowerCase();

				switch (trimmed) {
					case "help" -> {
						out.println("Commands:");
						out.println("  stats        - Show statistics for all brokers");
						out.println("  stats <name> - Show statistics for specific broker");
						out.println("  brokers      - List all known brokers");
						out.println("  total        - Show total message count");
						out.println("  live         - Stream live broker activity (Ctrl+C to stop)");
						out.println("  reset        - Reset all statistics");
						out.println("  exit         - Disconnect");
						out.println("ok");
					}
					case "stats" -> {
						out.println(getStatistics());
						out.println("ok");
					}
					case "brokers" -> {
						if (brokerMessageCounts.isEmpty()) {
							out.println("No brokers registered yet");
						} else {
							for (String broker : brokerMessageCounts.keySet()) {
								String address = brokerAddresses.getOrDefault(broker, "unknown");
								out.println("  " + broker + " @ " + address + " ("
										+ brokerMessageCounts.get(broker).get() + " messages)");
							}
						}
						out.println("ok");
					}
					case "total" -> {
						out.println("Total messages: " + totalMessages.get());
						out.println("ok");
					}
					case "live" -> {
						out.println("Streaming live activity... (send 'stop' to end)");
						liveClients.add(out);
						// Wait for stop command
						while (running) {
							if (in.ready()) {
								String cmd = in.readLine();
								if (cmd != null && cmd.trim().equalsIgnoreCase("stop")) {
									break;
								}
							}
							Thread.sleep(100);
						}
						liveClients.remove(out);
						out.println("ok");
					}
					case "reset" -> {
						statistics.clear();
						brokerMessageCounts.clear();
						brokerAddresses.clear();
						totalMessages.set(0);
						out.println("Statistics reset");
						out.println("ok");
					}
					case "exit" -> {
						out.println("ok bye");
						return;
					}
					default -> {
						if (trimmed.startsWith("stats ")) {
							String brokerName = trimmed.substring(6).trim();
							out.println(getStatisticsForBroker(brokerName));
							out.println("ok");
						} else {
							out.println("error unknown command. Type 'help' for available commands.");
						}
					}
				}
			}
		} catch (IOException | InterruptedException e) {
			// Client disconnected
		} finally {
			try {
				socket.close();
			} catch (IOException e) {
				// Ignore
			}
		}
	}

	// Maps broker identity (name@ip:port) to just the name for lookups
	private final ConcurrentHashMap<String, String> brokerAddresses = new ConcurrentHashMap<>();

	private void processMessage(String message) {
		// Message format: <broker-name>@<ip>:<port> <routing-key>
		// Example: "alpha@127.0.0.1:20001 key.one"
		String[] parts = message.split("\\s+", 2);
		if (parts.length < 2) {
			return; // Invalid message format
		}

		String brokerIdentity = parts[0]; // e.g., "alpha@127.0.0.1:20001"
		String routingKey = parts[1];

		// Parse broker name and address
		String brokerName;
		String brokerAddress;
		int atIndex = brokerIdentity.indexOf('@');
		if (atIndex > 0) {
			brokerName = brokerIdentity.substring(0, atIndex);
			brokerAddress = brokerIdentity.substring(atIndex + 1);
		} else {
			brokerName = brokerIdentity;
			brokerAddress = "unknown";
		}

		// Store the broker address mapping
		brokerAddresses.put(brokerName, brokerAddress);

		// Get or create the routing key map for this broker
		statistics.computeIfAbsent(brokerName, k -> new ConcurrentHashMap<>());

		// Get or create the counter for this routing key
		statistics.get(brokerName).computeIfAbsent(routingKey, k -> new AtomicInteger(0));

		// Increment the count
		statistics.get(brokerName).get(routingKey).incrementAndGet();

		// Increment broker message count
		brokerMessageCounts.computeIfAbsent(brokerName, k -> new AtomicInteger(0));
		brokerMessageCounts.get(brokerName).incrementAndGet();

		// Increment total message count
		totalMessages.incrementAndGet();

		// Notify live clients
		String timestamp = LocalTime.now().format(TIME_FORMAT);
		String liveMessage = "[" + timestamp + "] Broker '" + brokerName + "' (" + brokerAddress
				+ ") is processing a message";
		for (PrintWriter client : liveClients) {
			try {
				client.println(liveMessage);
			} catch (Exception e) {
				liveClients.remove(client);
			}
		}
	}

	@Override
	public void shutdown() {
		running = false;

		if (udpSocket != null && !udpSocket.isClosed()) {
			udpSocket.close();
		}

		if (adminSocket != null && !adminSocket.isClosed()) {
			try {
				adminSocket.close();
			} catch (IOException e) {
				// Ignore
			}
		}

		executorService.shutdown();
		try {
			if (!executorService.awaitTermination(500, TimeUnit.MILLISECONDS)) {
				executorService.shutdownNow();
			}
		} catch (InterruptedException e) {
			executorService.shutdownNow();
			Thread.currentThread().interrupt();
		}
	}

	@Override
	public int receivedMessages() {
		return totalMessages.get();
	}

	@Override
	public String getStatistics() {
		if (statistics.isEmpty()) {
			return "No statistics yet";
		}

		StringBuilder sb = new StringBuilder();
		sb.append("=== Monitoring Statistics ===\n");
		sb.append("Total messages: ").append(totalMessages.get()).append("\n\n");

		for (Map.Entry<String, ConcurrentHashMap<String, AtomicInteger>> brokerEntry : statistics.entrySet()) {
			String brokerName = brokerEntry.getKey();
			String brokerAddress = brokerAddresses.getOrDefault(brokerName, "unknown");
			int brokerTotal = brokerMessageCounts.getOrDefault(brokerName, new AtomicInteger(0)).get();
			sb.append("Broker '").append(brokerName).append("' @ ").append(brokerAddress)
					.append(" (").append(brokerTotal).append(" messages)\n");

			for (Map.Entry<String, AtomicInteger> keyEntry : brokerEntry.getValue().entrySet()) {
				String routingKey = keyEntry.getKey();
				int count = keyEntry.getValue().get();
				sb.append("  ").append(routingKey).append(": ").append(count).append("\n");
			}
			sb.append("\n");
		}

		return sb.toString().trim();
	}

	private String getStatisticsForBroker(String brokerName) {
		ConcurrentHashMap<String, AtomicInteger> brokerStats = statistics.get(brokerName);
		if (brokerStats == null) {
			return "No statistics for broker '" + brokerName + "'";
		}

		StringBuilder sb = new StringBuilder();
		String brokerAddress = brokerAddresses.getOrDefault(brokerName, "unknown");
		int brokerTotal = brokerMessageCounts.getOrDefault(brokerName, new AtomicInteger(0)).get();
		sb.append("Broker '").append(brokerName).append("' @ ").append(brokerAddress)
				.append(" (").append(brokerTotal).append(" messages)\n");

		for (Map.Entry<String, AtomicInteger> keyEntry : brokerStats.entrySet()) {
			String routingKey = keyEntry.getKey();
			int count = keyEntry.getValue().get();
			sb.append("  ").append(routingKey).append(": ").append(count).append("\n");
		}

		return sb.toString().trim();
	}

	public static void main(String[] args) {
		ComponentFactory.createMonitoringServer().run();
	}
}
