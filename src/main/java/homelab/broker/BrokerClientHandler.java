package homelab.broker;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Handles a single client connection to the broker.
 * Processes SMQP commands: exchange, queue, bind, publish, subscribe, exit.
 */
class BrokerClientHandler implements Runnable {
	private final Socket socket;
	private final Broker broker;

	// Per-session state
	private String currentExchangeName = null;
	private String currentQueueName = null;

	public BrokerClientHandler(Socket socket, Broker broker) {
		this.socket = socket;
		this.broker = broker;
	}

	@Override
	public void run() {
		try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
				PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

			// Sends greeting to the connected client
			out.println("ok SMQP");

			String line;
			while ((line = in.readLine()) != null) {
				String trimmed = line.trim();
				if (trimmed.isEmpty())
					continue;

				// Splits at one or more whitespace into at most 2 parts
				// Whitespaces are spaces, newlines, tabs, etc.
				String[] parts = trimmed.split("\\s+", 2);
				String cmd = parts[0].toLowerCase();

				switch (cmd) {
					// Sends out a goodbye message and terminates the connection
					case "exit" -> {
						out.println("ok bye");
						return;
					}
					case "exchange" -> handleExchange(parts, out);
					case "queue" -> handleQueue(parts, out);
					case "bind" -> handleBind(parts, out);
					case "publish" -> handlePublish(parts, out);
					case "subscribe" -> handleSubscribe(out, in);
					default -> out.println("error unknown command");
				}
			}
		} catch (IOException e) {
			// Connection closed
		}
	}

	private void handleExchange(String[] parts, PrintWriter out) {
		String[] args = parts[1].split("\\s+");
		if (parts.length < 2 || args.length < 2) {
			out.println("error usage: exchange <type> <name>");
			return;
		}

		String type = args[0].toLowerCase();
		String name = args[1];

		if (!type.equals("fanout") && !type.equals("direct") && !type.equals("topic") && !type.equals("default")) {
			out.println("error unknown exchange type");
			return;
		}

		// Checks if the passed paramaters fit an existing exchange
		// Terminates if the client is trying to recreate the same exchange with
		// different type
		Exchange existing = broker.getExchanges().get(name);
		if (existing != null && !existing.type.equals(type)) {
			out.println("error exchange already exists with different type");
			return;
		}

		// Creates the exchange if it doesn't exist yet
		broker.getExchanges().putIfAbsent(name, new Exchange(type));
		currentExchangeName = name;
		out.println("ok");
	}

	private void handleQueue(String[] parts, PrintWriter out) {
		if (parts.length < 2 || parts[1].trim().isEmpty()) {
			out.println("error usage: queue <name>");
			return;
		}

		String queueName = parts[1].trim().split("\\s+")[0];

		// Creates the queue if it doesn't exist yet
		broker.getQueues().computeIfAbsent(queueName, k -> new LinkedBlockingQueue<>());

		// Auto-bind to default exchange
		// In case the client doesn't bind it later
		Exchange defaultExchange = broker.getExchanges().get("default");
		if (defaultExchange != null) {
			defaultExchange.bind(queueName, queueName);
		}

		currentQueueName = queueName;
		out.println("ok");
	}

	private void handleBind(String[] parts, PrintWriter out) {
		if (parts.length < 2 || parts[1].trim().isEmpty()) {
			out.println("error usage: bind <binding-key>");
			return;
		}
		if (currentExchangeName == null) {
			out.println("error no exchange declared");
			return;
		}

		if (currentQueueName == null) {
			out.println("error no queue declared");
			return;
		}

		String bindingKey = parts[1].trim().split("\\s+")[0];
		broker.getExchanges().get(currentExchangeName).bind(currentQueueName, bindingKey);
		out.println("ok");
	}

	private void handlePublish(String[] parts, PrintWriter out) {
		if (parts.length < 2) {
			out.println("error usage: publish <routing-key> <message>");
			return;
		}
		String[] args = parts[1].split("\\s+", 2);
		if (args.length < 2) {
			out.println("error usage: publish <routing-key> <message>");
			return;
		}
		if (currentExchangeName == null) {
			out.println("error no exchange declared");
			return;
		}

		// Only gets an exchnage from the broker, when it was already declared
		Exchange exchange = broker.getExchanges().get(currentExchangeName);
		if (exchange == null) {
			out.println("error no exchange declared");
			return;
		}

		String routingKey = args[0];
		String message = args[1];

		// Gets a set of all queues interested in this message
		Set<String> targetQueues = exchange.route(routingKey);
		for (String queueName : targetQueues) {
			BlockingQueue<String> queue = broker.getQueues().get(queueName);
			if (queue != null) {
				queue.add(message);
			}
		}

		// Send monitoring data
		broker.sendMonitoringData(routingKey);

		out.println("ok");
	}

	private void handleSubscribe(PrintWriter out, BufferedReader in) {
		if (currentQueueName == null || broker.getQueues().get(currentQueueName) == null) {
			out.println("error no queue declared");
			return;
		}

		out.println("ok");

		BlockingQueue<String> queue = broker.getQueues().get(currentQueueName);
		try {
			while (broker.isRunning()) {
				// Waits 100ms for a message
				String message = queue.poll(100, TimeUnit.MILLISECONDS);
				if (message != null) {
					out.println(message);
				}
				// Afterwards, checks for a stop command
				if (in.ready()) {
					String command = in.readLine();
					if (command != null && command.trim().equalsIgnoreCase("stop")) {
						out.println("ok");
						break;
					}
				}
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (IOException e) {
			// Connection closed
		}
	}
}
