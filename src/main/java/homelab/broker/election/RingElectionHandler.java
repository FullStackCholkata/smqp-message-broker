package homelab.broker.election;

import homelab.broker.enums.ElectionState;
import homelab.config.BrokerConfig;

/**
 * Ring Election Algorithm implementation.
 * 
 * In the Ring algorithm:
 * - Each node sends election messages to the next node in the ring
 * - Election message contains the highest ID seen so far
 * - When a node receives its own ID, it becomes the leader
 * - The leader then sends a declare message around the ring
 */
public class RingElectionHandler extends AbstractElectionHandler {

	public RingElectionHandler(BrokerConfig config) {
		super(config);
	}

	@Override
	protected String processCommand(String command) {
		if (command == null || command.isBlank()) {
			return null;
		}

		String[] parts = command.split("\\s+");
		String cmd = parts[0].toLowerCase();

		return switch (cmd) {
			case "ping" -> handlePing();
			case "elect" -> handleElect(parts);
			case "declare" -> handleDeclare(parts);
			case "exit" -> "ok bye";
			default -> "error unknown command";
		};
	}

	private String handlePing() {
		// Reset heartbeat timeout when receiving ping from leader
		if (getLeader() != myId) {
			resetHeartbeatTimeout();
		}
		return "pong";
	}

	private String handleElect(String[] parts) {
		if (parts.length != 2) {
			return "error usage: elect <id>";
		}

		try {
			int receivedId = Integer.parseInt(parts[1]);

			// Reset heartbeat timeout when receiving election messages
			resetHeartbeatTimeout();

			if (receivedId == myId) {
				// My ID came back around - I am the leader!
				becomeLeader();
			} else if (receivedId > myId) {
				// Forward the higher ID
				forwardElect(receivedId);
			} else {
				// receivedId < myId - forward my own ID instead
				forwardElect(myId);
			}

			return "ok";
		} catch (NumberFormatException e) {
			return "error usage: elect <id>";
		}
	}

	private String handleDeclare(String[] parts) {
		if (parts.length != 2) {
			return "error usage: declare <id>";
		}

		try {
			int declaredLeaderId = Integer.parseInt(parts[1]);

			// Set the leader and transition to appropriate state
			setLeader(declaredLeaderId);

			// If I am not the leader, forward the declare message
			if (declaredLeaderId != myId) {
				setState(ElectionState.FOLLOWER);
				forwardDeclare(declaredLeaderId);
				// Restart heartbeat timeout since we are a follower
				startHeartbeatTimeout();
			} else {
				// I'm the leader - don't forward declare (it would loop forever)
				// State already set to LEADER in becomeLeader()
			}

			return "ack " + myId;
		} catch (NumberFormatException e) {
			return "error usage: declare <id>";
		}
	}

	private void becomeLeader() {
		setState(ElectionState.LEADER);
		setLeader(myId);

		// Stop timeout checking (we are the leader)
		cancelHeartbeatTimeout();

		// Register as leader in DNS
		registerAsDNSLeader();

		// Forward declare to peers and only then start sending heartbeats
		executorService.submit(() -> {
			// Send declare synchronously first - try all peers
			for (int i = 0; i < config.electionPeerPorts().length; i++) {
				String response = sendCommandToPeer(i, "declare " + myId);
				if (response != null) {
					break; // Successfully sent declare
				}
			}
			// After declare is sent, start sending heartbeats
			startHeartbeatSender();
		});
	}

	private void forwardElect(int id) {
		executorService.submit(() -> {
			// Try to send to all peers until one succeeds
			for (int i = 0; i < config.electionPeerPorts().length; i++) {
				String response = sendCommandToPeer(i, "elect " + id);
				if (response != null) {
					return; // Successfully forwarded
				}
			}
			// All peers unreachable - will retry on next timeout
		});
	}

	private void forwardDeclare(int id) {
		executorService.submit(() -> {
			// Try to send to all peers until one succeeds
			for (int i = 0; i < config.electionPeerPorts().length; i++) {
				String response = sendCommandToPeer(i, "declare " + id);
				if (response != null) {
					return; // Successfully forwarded
				}
			}
			// All peers unreachable
		});
	}

	private void resetHeartbeatTimeout() {
		cancelHeartbeatTimeout();
		startHeartbeatTimeout();
	}

	@Override
	public void initiateElection() {
		// Only start election if we're not already a candidate or leader
		if (!compareAndSetState(ElectionState.FOLLOWER, ElectionState.CANDIDATE)) {
			// Already in election or already leader
			return;
		}

		// Cancel any existing timeout
		cancelHeartbeatTimeout();

		// Reset leader
		setLeader(-1);

		// Send elect message with my ID to the next peer in the ring
		executorService.submit(() -> {
			// Try to send to all peers until one succeeds
			boolean sent = false;
			for (int i = 0; i < config.electionPeerPorts().length; i++) {
				String response = sendCommandToPeer(i, "elect " + myId);
				if (response != null) {
					sent = true;
					break;
				}
			}
			if (!sent) {
				// All peers unreachable - go back to follower and restart timeout
				setState(ElectionState.FOLLOWER);
				startHeartbeatTimeout();
			}
		});
	}

	@Override
	protected void onHeartbeatTimeout() {
		if (running && getState() != ElectionState.LEADER) {
			// Only initiate election if we are not the leader
			initiateElection();
		}
	}
}
