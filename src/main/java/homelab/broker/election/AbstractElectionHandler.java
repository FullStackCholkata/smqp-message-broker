package homelab.broker.election;

import homelab.broker.enums.ElectionState;
import homelab.config.BrokerConfig;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Abstract base class for election handlers.
 * Provides common functionality like server socket, heartbeat mechanism, etc.
 */
public abstract class AbstractElectionHandler implements IElectionHandler {
	protected final BrokerConfig config;
	protected final int myId;
	protected final AtomicInteger leaderId = new AtomicInteger(-1);
	protected final AtomicReference<ElectionState> state = new AtomicReference<>(ElectionState.FOLLOWER);

	protected ServerSocket serverSocket;
	protected final ExecutorService executorService;
	protected final ScheduledExecutorService scheduler;
	protected volatile boolean running;

	protected ScheduledFuture<?> heartbeatTimeoutFuture;
	protected ScheduledFuture<?> heartbeatSenderFuture;

	protected AbstractElectionHandler(BrokerConfig config) {
		this.config = config;
		this.myId = config.electionId();
		this.executorService = Executors.newVirtualThreadPerTaskExecutor();
		this.scheduler = Executors.newSingleThreadScheduledExecutor();
	}

	@Override
	public void start() {
		running = true;
		try {
			serverSocket = new ServerSocket(config.electionPort());
			executorService.submit(this::acceptConnections);
			startHeartbeatTimeout();
		} catch (IOException e) {
			throw new RuntimeException("Failed to start election server socket on port " + config.electionPort(), e);
		}
	}

	private void acceptConnections() {
		try {
			while (running) {
				Socket clientSocket = serverSocket.accept();
				executorService.submit(() -> handleConnection(clientSocket));
			}
		} catch (SocketException e) {
			if (running) {
				System.err.println("error unexpected socket closure: " + e.getMessage());
			}
		} catch (IOException e) {
			if (running) {
				System.err.println("error accepting election connection: " + e.getMessage());
			}
		}
	}

	protected void handleConnection(Socket clientSocket) {
		try (clientSocket;
				BufferedReader in = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
				PrintWriter out = new PrintWriter(clientSocket.getOutputStream(), true)) {

			out.println("ok LEP");

			String line;
			while ((line = in.readLine()) != null) {
				String response = processCommand(line.trim());
				if (response != null) {
					out.println(response);
				}
				if ("exit".equalsIgnoreCase(line.trim())) {
					break;
				}
			}
		} catch (IOException e) {
			// Connection closed
		}
	}

	protected abstract String processCommand(String command);

	protected void startHeartbeatTimeout() {
		cancelHeartbeatTimeout();
		heartbeatTimeoutFuture = scheduler.schedule(
				this::onHeartbeatTimeout,
				config.electionHeartbeatTimeoutMs(),
				TimeUnit.MILLISECONDS);
	}

	protected void cancelHeartbeatTimeout() {
		if (heartbeatTimeoutFuture != null && !heartbeatTimeoutFuture.isDone()) {
			heartbeatTimeoutFuture.cancel(false);
		}
	}

	protected void onHeartbeatTimeout() {
		// Timeout reached, initiate election
		if (running) {
			initiateElection();
		}
	}

	protected void startHeartbeatSender() {
		cancelHeartbeatSender();
		long interval = config.electionHeartbeatTimeoutMs() / 2;
		heartbeatSenderFuture = scheduler.scheduleAtFixedRate(
				this::sendHeartbeats,
				0,
				interval,
				TimeUnit.MILLISECONDS);
	}

	protected void cancelHeartbeatSender() {
		if (heartbeatSenderFuture != null && !heartbeatSenderFuture.isDone()) {
			heartbeatSenderFuture.cancel(false);
		}
	}

	protected void sendHeartbeats() {
		for (int i = 0; i < config.electionPeerPorts().length; i++) {
			final int index = i;
			executorService.submit(() -> sendPingToPeer(index));
		}
	}

	protected void sendPingToPeer(int peerIndex) {
		String host = config.electionPeerHosts()[peerIndex];
		int port = config.electionPeerPorts()[peerIndex];

		try (Socket socket = new Socket(host, port);
				BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
				PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

			socket.setSoTimeout(500);
			in.readLine(); // Read greeting
			out.println("ping");
			in.readLine(); // Read pong
		} catch (IOException e) {
			// Peer unreachable
		}
	}

	protected String sendCommandToPeer(int peerIndex, String command) {
		String host = config.electionPeerHosts()[peerIndex];
		int port = config.electionPeerPorts()[peerIndex];

		try (Socket socket = new Socket(host, port);
				BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
				PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

			socket.setSoTimeout(500);
			in.readLine(); // Read greeting
			out.println(command);
			return in.readLine();
		} catch (IOException e) {
			return null; // Peer unreachable
		}
	}

	protected void registerAsDNSLeader() {
		try (Socket dnsSocket = new Socket(config.dnsHost(), config.dnsPort());
				BufferedReader in = new BufferedReader(new InputStreamReader(dnsSocket.getInputStream()));
				PrintWriter out = new PrintWriter(dnsSocket.getOutputStream(), true)) {

			String greeting = in.readLine();
			if (!"ok SDP".equals(greeting)) {
				return;
			}

			out.println("register " + config.electionDomain() + " " + config.host() + ":" + config.port());
			in.readLine(); // Read response
			out.println("exit");
		} catch (IOException e) {
			System.err.println("error registering as leader in DNS: " + e.getMessage());
		}
	}

	@Override
	public int getLeader() {
		return leaderId.get();
	}

	@Override
	public void setLeader(int leaderId) {
		this.leaderId.set(leaderId);
	}

	@Override
	public ElectionState getState() {
		return state.get();
	}

	/**
	 * Sets the election state of this broker.
	 * 
	 * @param newState the new ElectionState
	 */
	protected void setState(ElectionState newState) {
		this.state.set(newState);
	}

	/**
	 * Atomically sets the state if it matches the expected state.
	 * 
	 * @param expected the expected current state
	 * @param newState the new state to set
	 * @return true if successful, false if the current state was not as expected
	 */
	protected boolean compareAndSetState(ElectionState expected, ElectionState newState) {
		return this.state.compareAndSet(expected, newState);
	}

	@Override
	public void shutdown() {
		running = false;
		setState(ElectionState.FOLLOWER);
		cancelHeartbeatTimeout();
		cancelHeartbeatSender();

		try {
			if (serverSocket != null && !serverSocket.isClosed()) {
				serverSocket.close();
			}
		} catch (IOException e) {
			// Ignore
		}

		executorService.shutdown();
		scheduler.shutdown();

		try {
			if (!executorService.awaitTermination(500, TimeUnit.MILLISECONDS)) {
				executorService.shutdownNow();
			}
			if (!scheduler.awaitTermination(500, TimeUnit.MILLISECONDS)) {
				scheduler.shutdownNow();
			}
		} catch (InterruptedException e) {
			executorService.shutdownNow();
			scheduler.shutdownNow();
			Thread.currentThread().interrupt();
		}
	}
}
