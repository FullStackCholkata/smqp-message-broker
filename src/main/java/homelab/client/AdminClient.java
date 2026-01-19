package homelab.client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Admin client for connecting to the Monitoring Server.
 * Provides commands to view statistics and live broker activity.
 */
public class AdminClient {
	private final String host;
	private final int port;
	private Socket socket;
	private BufferedReader in;
	private PrintWriter out;
	private final AtomicBoolean connected = new AtomicBoolean(false);

	public AdminClient(String host, int port) {
		this.host = host;
		this.port = port;
	}

	/**
	 * Connects to the monitoring server.
	 */
	public boolean connect() {
		try {
			socket = new Socket(host, port);
			in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
			out = new PrintWriter(socket.getOutputStream(), true);

			// Read greeting
			String greeting = in.readLine();
			if (greeting != null && greeting.startsWith("ok")) {
				connected.set(true);
				System.out.println("Connected to monitoring server at " + host + ":" + port);
				System.out.println("Greeting: " + greeting);
				return true;
			}
		} catch (IOException e) {
			System.err.println("Failed to connect: " + e.getMessage());
		}
		return false;
	}

	/**
	 * Sends a command and returns the response.
	 */
	public String sendCommand(String command) {
		if (!connected.get()) {
			return null;
		}
		try {
			out.println(command);
			StringBuilder response = new StringBuilder();
			String line;
			while ((line = in.readLine()) != null) {
				if (line.equals("ok") || line.equals("ok bye")) {
					break;
				}
				if (line.startsWith("error")) {
					return line;
				}
				response.append(line).append("\n");
			}
			return response.toString().trim();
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
		System.out.println("\n=== Monitoring Admin Client ===");
		System.out.println("Commands:");
		System.out.println("  stats          - Show statistics for all brokers");
		System.out.println("  stats <name>   - Show statistics for specific broker");
		System.out.println("  brokers        - List all known brokers");
		System.out.println("  total          - Show total message count");
		System.out.println("  live           - Stream live broker activity");
		System.out.println("  reset          - Reset all statistics");
		System.out.println("  exit           - Disconnect and exit");
		System.out.println();

		while (connected.get()) {
			System.out.print("admin> ");
			if (!scanner.hasNextLine())
				break;

			String line = scanner.nextLine().trim();
			if (line.isEmpty())
				continue;

			if (line.equalsIgnoreCase("exit")) {
				sendCommand("exit");
				break;
			}

			if (line.equalsIgnoreCase("live")) {
				startLiveMode(scanner);
				continue;
			}

			String response = sendCommand(line);
			if (response != null && !response.isEmpty()) {
				System.out.println(response);
			}
		}

		disconnect();
	}

	/**
	 * Enters live streaming mode to see broker activity in real-time.
	 */
	private void startLiveMode(Scanner scanner) {
		System.out.println("Starting live mode... (type 'stop' to exit)");
		out.println("live");

		// Start a thread to read live messages
		AtomicBoolean liveMode = new AtomicBoolean(true);
		Thread reader = Thread.startVirtualThread(() -> {
			try {
				while (liveMode.get() && connected.get()) {
					if (in.ready()) {
						String line = in.readLine();
						if (line != null) {
							if (line.equals("ok")) {
								break;
							}
							if (!line.startsWith("Streaming")) {
								System.out.println(line);
							}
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
				liveMode.set(false);
				out.println("stop");
				break;
			}
		}

		try {
			reader.join(1000);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}

		// Drain any leftover responses from the buffer
		try {
			Thread.sleep(100); // Give server time to send final response
			while (in.ready()) {
				String leftover = in.readLine();
				if (leftover == null || leftover.equals("ok")) {
					break;
				}
			}
		} catch (IOException | InterruptedException e) {
			// Ignore
		}

		System.out.println("Live mode ended.");
	}

	/**
	 * Disconnects from the monitoring server.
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
	 * Main entry point for standalone admin client.
	 */
	public static void main(String[] args) {
		String host = "127.0.0.1";
		int port = 12001;

		// Parse arguments
		for (String arg : args) {
			if (arg.startsWith("--host=")) {
				host = arg.substring(7);
			} else if (arg.startsWith("--port=")) {
				port = Integer.parseInt(arg.substring(7));
			}
		}

		AdminClient client = new AdminClient(host, port);

		if (!client.connect()) {
			System.exit(1);
		}

		// Add shutdown hook
		Runtime.getRuntime().addShutdownHook(new Thread(client::disconnect));

		client.interactive();
	}
}
