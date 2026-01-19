package homelab.broker.election;

import homelab.broker.enums.ElectionState;
import homelab.config.BrokerConfig;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Bully Election Algorithm implementation.
 * 
 * In the Bully algorithm:
 * - When a node detects the leader is down, it initiates an election
 * - It sends election messages to all nodes with HIGHER IDs
 * - If it receives OK from any higher ID node, it waits for that node to become
 * leader
 * - If no higher ID node responds, it declares itself as leader
 * - When becoming leader, it sends declare messages to ALL peers
 */
public class BullyElectionHandler extends AbstractElectionHandler {

	public BullyElectionHandler(BrokerConfig config) {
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
			int senderId = Integer.parseInt(parts[1]);

			// Reset heartbeat timeout when receiving election messages
			resetHeartbeatTimeout();

			// If we receive an election from a lower ID, we need to respond and start our
			// own election
			if (senderId < myId) {
				// Start our own election (in background to not block the response)
				executorService.submit(this::initiateElection);
			}
			// If sender has higher ID, we just acknowledge (do nothing special)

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

			// Set the leader and transition to follower state
			setLeader(declaredLeaderId);
			setState(ElectionState.FOLLOWER);

			// Cancel sending heartbeats if we were leader
			cancelHeartbeatSender();

			// Restart heartbeat timeout to detect if this leader fails
			startHeartbeatTimeout();

			return "ack " + myId;
		} catch (NumberFormatException e) {
			return "error usage: declare <id>";
		}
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

		// Find all peers with higher IDs
		boolean hasHigherPeers = false;
		AtomicBoolean receivedOkFromHigher = new AtomicBoolean(false);
		CountDownLatch latch = new CountDownLatch(countHigherIdPeers());

		for (int i = 0; i < config.electionPeerIds().length; i++) {
			int peerId = config.electionPeerIds()[i];
			if (peerId > myId) {
				hasHigherPeers = true;
				final int peerIndex = i;
				executorService.submit(() -> {
					try {
						String response = sendCommandToPeer(peerIndex, "elect " + myId);
						if ("ok".equalsIgnoreCase(response)) {
							receivedOkFromHigher.set(true);
						}
					} finally {
						latch.countDown();
					}
				});
			}
		}

		if (!hasHigherPeers) {
			// No higher ID peers - we are the leader
			becomeLeader();
			return;
		}

		// Wait for responses from higher ID peers
		executorService.submit(() -> {
			try {
				latch.await(300, TimeUnit.MILLISECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}

			if (receivedOkFromHigher.get()) {
				// A higher ID node responded - wait for it to become leader
				// Go back to follower and restart timeout to wait for declare message
				setState(ElectionState.FOLLOWER);
				startHeartbeatTimeout();
			} else {
				// No higher ID peer responded - we are the leader
				becomeLeader();
			}
		});
	}

	private int countHigherIdPeers() {
		int count = 0;
		for (int peerId : config.electionPeerIds()) {
			if (peerId > myId) {
				count++;
			}
		}
		return count;
	}

	private void becomeLeader() {
		setState(ElectionState.LEADER);
		setLeader(myId);

		// Stop timeout checking (we are the leader)
		cancelHeartbeatTimeout();

		// Register as leader in DNS
		registerAsDNSLeader();

		// Send declare to ALL peers
		CountDownLatch declareLatch = new CountDownLatch(config.electionPeerIds().length);
		for (int i = 0; i < config.electionPeerIds().length; i++) {
			final int peerIndex = i;
			executorService.submit(() -> {
				try {
					sendCommandToPeer(peerIndex, "declare " + myId);
				} finally {
					declareLatch.countDown();
				}
			});
		}

		// Wait for declare to complete, then start heartbeats
		executorService.submit(() -> {
			try {
				declareLatch.await(500, TimeUnit.MILLISECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			// Start sending heartbeats
			startHeartbeatSender();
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
