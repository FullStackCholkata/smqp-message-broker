package homelab.broker.election;

import homelab.config.BrokerConfig;

/**
 * Factory for creating election handlers based on election type.
 */
public class ElectionHandlerFactory {

	/**
	 * Creates an election handler based on the configured election type.
	 * 
	 * @param config the broker configuration
	 * @return the appropriate election handler, or null if election type is "none"
	 *         or not configured
	 */
	public static IElectionHandler createElectionHandler(BrokerConfig config) {
		if (config.electionType() == null || config.electionType().isBlank()) {
			return null;
		}

		return switch (config.electionType().toLowerCase()) {
			case "ring" -> new RingElectionHandler(config);
			case "bully" -> new BullyElectionHandler(config);
			case "raft" -> new RaftElectionHandler(config);
			case "none" -> null;
			default -> null;
		};
	}
}
