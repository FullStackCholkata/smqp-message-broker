package homelab.broker.election;

import homelab.broker.enums.ElectionState;
import homelab.config.BrokerConfig;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Raft Election Algorithm implementation.
 * 
 * In the Raft algorithm:
 * - When a node times out, it becomes a candidate and requests votes from all
 * peers
 * - Each node votes for the first candidate it receives from in each term
 * - A candidate becomes leader if it receives votes from a majority of nodes
 * - The leader then sends declare messages to all peers
 */
public class RaftElectionHandler extends AbstractElectionHandler {

	private final AtomicInteger votedFor = new AtomicInteger(-1);

	public RaftElectionHandler(BrokerConfig config) {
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
			int candidateId = Integer.parseInt(parts[1]);

			// Reset heartbeat timeout when receiving election messages
			resetHeartbeatTimeout();

			// Vote for this candidate if we haven't voted yet
			int currentVote = votedFor.get();
			if (currentVote == -1 || currentVote == candidateId) {
				votedFor.set(candidateId);
				// Return vote for the candidate
				return "vote " + myId + " " + candidateId;
			} else {
				// Already voted for someone else
				return "vote " + myId + " " + currentVote;
			}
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

			// Reset voted for the next election
			votedFor.set(-1);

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

		// Vote for myself
		votedFor.set(myId);

		// Count votes (start with 1 - voting for myself)
		AtomicInteger votesForMe = new AtomicInteger(1);
		int totalPeers = config.electionPeerIds().length;
		int totalNodes = totalPeers + 1; // peers + myself
		int majority = (totalNodes / 2) + 1;

		CountDownLatch latch = new CountDownLatch(totalPeers);

		for (int i = 0; i < totalPeers; i++) {
			final int peerIndex = i;
			executorService.submit(() -> {
				try {
					String response = sendCommandToPeer(peerIndex, "elect " + myId);
					if (response != null && response.startsWith("vote ")) {
						// Parse vote response: "vote <senderId> <candidateId>"
						String[] parts = response.split("\\s+");
						if (parts.length >= 3) {
							int votedForId = Integer.parseInt(parts[2]);
							if (votedForId == myId) {
								votesForMe.incrementAndGet();
							}
						}
					}
				} catch (Exception e) {
					// Peer unreachable or error parsing
				} finally {
					latch.countDown();
				}
			});
		}

		// Wait for responses
		executorService.submit(() -> {
			try {
				latch.await(300, TimeUnit.MILLISECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}

			if (votesForMe.get() >= majority) {
				// We have majority - become leader
				becomeLeader();
			} else {
				// Did not get majority - go back to follower and wait for someone else
				setState(ElectionState.FOLLOWER);
				votedFor.set(-1);
				startHeartbeatTimeout();
			}
		});
	}

	private void becomeLeader() {
		setState(ElectionState.LEADER);
		setLeader(myId);
		votedFor.set(-1);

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
