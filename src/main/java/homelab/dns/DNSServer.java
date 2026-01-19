package homelab.dns;

import homelab.config.DNSServerConfig;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class DNSServer implements IDNSServer {
	private final DNSServerConfig config;
	private final ServerSocket serverSocket;
	private final ConcurrentHashMap<String, String> domains;
	private final ExecutorService executorService;
	private volatile boolean running;

	public DNSServer(DNSServerConfig config) {
		this.config = config;
		this.running = false;
		// Creates ExecutorService with virtual thread factory
		this.executorService = Executors.newVirtualThreadPerTaskExecutor();
		try {
			serverSocket = new ServerSocket(this.config.port());
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
		domains = new ConcurrentHashMap<>();
	}

	@Override
	public void run() {
		running = true;
		try {
			while (running) {
				Socket clientSocket = serverSocket.accept();
				// Submit client handler to executor service (uses virtual threads)
				executorService.submit(new DNSServerClientHandler(clientSocket));
			}
		} catch (SocketException e) {
			// Expected during shutdown - serverSocket was closed
			if (running) {
				// If we're still supposed to be running, this is unexpected
				System.err.println("error unexpected socket closure: " + e.getMessage());
			}
		} catch (IOException e) {
			if (running) {
				System.err.println("error accepting client connection: " + e.getMessage());
			}
		}
	}

	@Override
	public void shutdown() {
		running = false; // Signal threads to stop

		// Close server socket FIRST to stop accepting new connections
		try {
			if (serverSocket != null && !serverSocket.isClosed()) {
				// This causes accept() to throw SocketException
				serverSocket.close();
			}
		} catch (IOException e) {
			System.err.println("error closing server socket: " + e.getMessage());
		}

		// Now shutdown executor service gracefully
		// .shutdown() makes us stop accepting new tasks; it does not interrupt running
		// tasks
		executorService.shutdown();
		try {
			// Wait briefly for active client handlers to finish (max 500ms)
			if (!executorService.awaitTermination(500, TimeUnit.MILLISECONDS)) {
				// Force shutdown if timeout exceeded
				executorService.shutdownNow();
				// Wait a bit more after forcing shutdown
				// .shutdownNow() interrupts running tasks but does not wait for them to finish
				executorService.awaitTermination(200, TimeUnit.MILLISECONDS);
			}
		} catch (InterruptedException e) {
			executorService.shutdownNow();
			Thread.currentThread().interrupt();
		}
	}

	private class DNSServerClientHandler implements Runnable {
		private final Socket socket;

		public DNSServerClientHandler(Socket socket) {
			this.socket = socket;
		}

		@Override
		public void run() {
			try (
					var in = new java.io.BufferedReader(new java.io.InputStreamReader(socket.getInputStream()));
					var out = new java.io.PrintWriter(socket.getOutputStream(), true)) {
				// Send greeting
				out.println("ok SDP");

				// Command loop
				String line;
				while ((line = in.readLine()) != null) {
					String response = handleCommand(line.trim());
					out.println(response);

					// Exit if "exit" command was sent
					if (line.trim().equals("exit")) {
						break;
					}
				}

			} catch (IOException e) {
				System.err.println("error handling client: " + e.getMessage());
			} finally {
				try {
					socket.close();
				} catch (IOException e) {
					System.err.println("error closing client socket: " + e.getMessage());
				}
			}
		}

		private String handleCommand(String command) {
			String[] parts = command.trim().split(" ");

			if (parts.length == 0) {
				return "error usage: <command> <args>";
			}

			String cmd = parts[0];

			switch (cmd) {
				case "register":
					if (parts.length != 3) {
						return "error usage: register <name> <ip:port>";
					}
					domains.put(parts[1], parts[2]);
					return "ok";

				case "resolve":
					if (parts.length != 2) {
						return "error usage: resolve <name>";
					}
					String address = domains.get(parts[1]);
					if (address == null) {
						return "error domain not found";
					}
					return address;

				case "unregister":
					if (parts.length != 2) {
						return "error usage: unregister <name>";
					}
					domains.remove(parts[1]);
					return "ok";

				case "exit":
					return "ok bye";

				default:
					return "error usage: <command> <args>";
			}
		}
	}
}
