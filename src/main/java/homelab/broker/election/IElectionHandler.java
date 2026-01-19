package homelab.broker.election;

import homelab.broker.enums.ElectionState;

/**
 * Interface for election handlers that implement different election algorithms.
 */
public interface IElectionHandler {
	/**
	 * Starts the election handler (server socket and timeout mechanism).
	 */
	void start();

	/**
	 * Initiates an election process.
	 */
	void initiateElection();

	/**
	 * Gets the current leader ID.
	 * 
	 * @return the leader ID, or -1 if no leader has been elected
	 */
	int getLeader();

	/**
	 * Sets the leader ID.
	 * 
	 * @param leaderId the ID of the leader
	 */
	void setLeader(int leaderId);

	/**
	 * Gets the current election state of this broker.
	 * 
	 * @return the current ElectionState (FOLLOWER, CANDIDATE, or LEADER)
	 */
	ElectionState getState();

	/**
	 * Shuts down the election handler.
	 */
	void shutdown();
}
