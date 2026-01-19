package homelab.broker;

import homelab.ComponentFactory;
import homelab.broker.election.ElectionHandlerFactory;
import homelab.broker.election.IElectionHandler;
import homelab.config.BrokerConfig;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class Broker implements IBroker {
	private final BrokerConfig config;
	private final ServerSocket serverSocket;
	private final ExecutorService executorService;
	private volatile boolean running;

	// Global exchanges: name -> Exchange
	private final ConcurrentHashMap<String, Exchange> exchanges = new ConcurrentHashMap<>();
	// Global queues: name -> BlockingQueue
	private final ConcurrentHashMap<String, BlockingQueue<String>> queues = new ConcurrentHashMap<>();

	// Election handler for leader election
	private final IElectionHandler electionHandler;

	// UDP socket for monitoring
	private DatagramSocket monitoringSocket;

	public Broker(BrokerConfig config) {
		this.config = config;
		this.running = false;

		// Sets up ExecutorService with virtual thread factory
		// The ExecutorService will create and manage virtual threads for client
		// connections
		this.executorService = Executors.newVirtualThreadPerTaskExecutor();

		// Sets up the default exchange where every queue will be bound to before a
		// specified binding key is provided
		this.exchanges.put("default", new Exchange("default"));

		try {
			this.serverSocket = new ServerSocket(config.port());
		} catch (IOException e) {
			throw new RuntimeException("Failed to start server socket", e);
		}

		// Create election handler based on configuration
		this.electionHandler = ElectionHandlerFactory.createElectionHandler(config);

		// Initialize UDP socket for monitoring
		try {
			this.monitoringSocket = new DatagramSocket();
		} catch (SocketException e) {
			System.err.println("error creating monitoring socket: " + e.getMessage());
		}
	}

	@Override
	public void run() {
		registerAtDNS();

		// Start election handler if configured
		if (electionHandler != null) {
			electionHandler.start();
		}

		running = true;

		try {
			while (running) {
				Socket clientSocket = serverSocket.accept();
				executorService.submit(new BrokerClientHandler(clientSocket, this));
			}
		} catch (SocketException e) {
			if (running)
				System.err.println("error unexpected socket closure: " + e.getMessage());
		} catch (IOException e) {
			if (running)
				System.err.println("error accepting client connection: " + e.getMessage());
		}
	}

	@Override
	public void shutdown() {
		running = false;

		// Shutdown election handler first
		if (electionHandler != null) {
			electionHandler.shutdown();
		}

		// Close monitoring socket
		if (monitoringSocket != null && !monitoringSocket.isClosed()) {
			monitoringSocket.close();
		}

		try {
			if (serverSocket != null && !serverSocket.isClosed()) {
				// This causes accept() to throw SocketException
				serverSocket.close();
			}
		} catch (IOException e) {
			System.err.println("error closing server socket: " + e.getMessage());
		}

		// Initiates graceful shutdown so no new tasks can be accepted
		executorService.shutdown();
		try {
			// Wait up to 500ms for existing client handlers to finish naturally
			// If they didn't finish in time, force shutdown
			if (!executorService.awaitTermination(500, TimeUnit.MILLISECONDS)) {
				executorService.shutdownNow();
				// Give interrupted threads 200ms to clean up and exit
				executorService.awaitTermination(200, TimeUnit.MILLISECONDS);
			}
		} catch (InterruptedException e) {
			// This thread was interrupted while waiting, so we shut it down immediately
			executorService.shutdownNow();
			Thread.currentThread().interrupt();
		}
	}

	private void registerAtDNS() {
		try (Socket dnsSocket = new Socket(config.dnsHost(), config.dnsPort());
				BufferedReader in = new BufferedReader(new InputStreamReader(dnsSocket.getInputStream()));
				PrintWriter out = new PrintWriter(dnsSocket.getOutputStream(), true)) {

			// Expects 'ok SDP' from DNS server
			String greeting = in.readLine();
			if (!"ok SDP".equals(greeting)) {
				System.err.println("error unexpected DNS greeting: " + greeting);
				return;
			}

			// Sends registration command
			out.println("register " + config.domain() + " " + config.host() + ":" + config.port());
			// Expects 'ok' from DNS server
			String response = in.readLine();
			if (!"ok".equals(response)) {
				System.err.println("error DNS registration failed: " + response);
				return;
			}

			// Exits the connection
			out.println("exit");
		} catch (IOException e) {
			System.err.println("error DNS server connection failed: " + e.getMessage());
		}
	}

	public boolean isRunning() {
		return running;
	}

	public ConcurrentHashMap<String, Exchange> getExchanges() {
		return exchanges;
	}

	public ConcurrentHashMap<String, BlockingQueue<String>> getQueues() {
		return queues;
	}

	@Override
	public int getId() {
		return config.electionId();
	}

	@Override
	public void initiateElection() {
		if (electionHandler != null) {
			electionHandler.initiateElection();
		}
	}

	@Override
	public int getLeader() {
		if (electionHandler != null) {
			return electionHandler.getLeader();
		}
		return -1;
	}

	/**
	 * Sends monitoring data to the monitoring server via UDP.
	 * Message format: <broker-name>@<ip>:<port> <routing-key>
	 * 
	 * @param routingKey the routing key of the published message
	 */
	public void sendMonitoringData(String routingKey) {
		if (monitoringSocket == null || monitoringSocket.isClosed()) {
			return;
		}

		try {
			String brokerIdentity = config.domain() + "@" + config.host() + ":" + config.port();
			String message = brokerIdentity + " " + routingKey;
			byte[] buffer = message.getBytes();
			InetAddress monitoringAddress = InetAddress.getByName(config.monitoringHost());
			DatagramPacket packet = new DatagramPacket(buffer, buffer.length, monitoringAddress,
					config.monitoringPort());
			monitoringSocket.send(packet);
		} catch (IOException e) {
			// Silently ignore monitoring errors - monitoring should not affect broker
			// operation
		}
	}

	public static void main(String[] args) {
		ComponentFactory.createBroker().run();
	}
}