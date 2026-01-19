package homelab.config;

import java.util.Objects;

public record BrokerConfig(
		String componentId,
		String host,
		int port,
		String dnsHost,
		int dnsPort,
		String domain,
		int electionId,
		String electionType,
		int electionPort,
		String electionDomain,
		String[] electionPeerHosts,
		int[] electionPeerPorts,
		int[] electionPeerIds,
		long electionHeartbeatTimeoutMs,
		String monitoringHost,
		int monitoringPort) {
	@Override
	public boolean equals(Object o) {
		if (this == o)
			return true;
		if (o == null || getClass() != o.getClass())
			return false;
		BrokerConfig that = (BrokerConfig) o;
		return dnsPort == that.dnsPort &&
				port == that.port &&
				electionId == that.electionId &&
				electionPort == that.electionPort &&
				electionHeartbeatTimeoutMs == that.electionHeartbeatTimeoutMs &&
				monitoringPort == that.monitoringPort &&
				Objects.equals(domain, that.domain) &&
				Objects.equals(dnsHost, that.dnsHost) &&
				Objects.equals(host, that.host) &&
				Objects.equals(componentId, that.componentId) &&
				Objects.equals(electionType, that.electionType) &&
				Objects.equals(electionDomain, that.electionDomain) &&
				Objects.equals(monitoringHost, that.monitoringHost) &&
				Objects.deepEquals(electionPeerIds, that.electionPeerIds) &&
				Objects.deepEquals(electionPeerPorts, that.electionPeerPorts) &&
				Objects.deepEquals(electionPeerHosts, that.electionPeerHosts);
	}

	/**
	 * Creates a BrokerConfig with default values for a single-broker setup.
	 */
	public static BrokerConfig defaults() {
		return new BrokerConfig(
				"broker-1", // componentId
				"127.0.0.1", // host
				20000, // port
				"127.0.0.1", // dnsHost
				10000, // dnsPort
				"broker", // domain
				1, // electionId
				"none", // electionType
				30000, // electionPort
				"leader", // electionDomain
				new String[0], // electionPeerHosts
				new int[0], // electionPeerPorts
				new int[0], // electionPeerIds
				3000, // electionHeartbeatTimeoutMs
				"127.0.0.1", // monitoringHost
				12000 // monitoringPort
		);
	}

	/**
	 * Creates a BrokerConfig from environment variables or defaults.
	 */
	public static BrokerConfig fromEnv() {
		return builder()
				.componentId(System.getenv().getOrDefault("BROKER_COMPONENT_ID", "broker-1"))
				.host(System.getenv().getOrDefault("BROKER_HOST", "127.0.0.1"))
				.port(Integer.parseInt(System.getenv().getOrDefault("BROKER_PORT", "20000")))
				.dnsHost(System.getenv().getOrDefault("DNS_HOST", "127.0.0.1"))
				.dnsPort(Integer.parseInt(System.getenv().getOrDefault("DNS_PORT", "10000")))
				.domain(System.getenv().getOrDefault("BROKER_DOMAIN", "broker"))
				.electionId(Integer.parseInt(System.getenv().getOrDefault("ELECTION_ID", "1")))
				.electionType(System.getenv().getOrDefault("ELECTION_TYPE", "none"))
				.electionPort(Integer.parseInt(System.getenv().getOrDefault("ELECTION_PORT", "30000")))
				.electionDomain(System.getenv().getOrDefault("ELECTION_DOMAIN", "leader"))
				.electionHeartbeatTimeoutMs(
						Long.parseLong(System.getenv().getOrDefault("ELECTION_HEARTBEAT_TIMEOUT_MS", "3000")))
				.monitoringHost(System.getenv().getOrDefault("MONITORING_HOST", "127.0.0.1"))
				.monitoringPort(Integer.parseInt(System.getenv().getOrDefault("MONITORING_PORT", "12000")))
				.peersFromString(System.getenv().getOrDefault("BROKER_PEERS", ""))
				.build();
	}

	/**
	 * Creates a BrokerConfig builder for fluent configuration.
	 */
	public static Builder builder() {
		return new Builder();
	}

	/**
	 * Builder class for BrokerConfig.
	 */
	public static class Builder {
		private String componentId = "broker-1";
		private String host = "127.0.0.1";
		private int port = 20000;
		private String dnsHost = "127.0.0.1";
		private int dnsPort = 10000;
		private String domain = "broker";
		private int electionId = 1;
		private String electionType = "none";
		private int electionPort = 30000;
		private String electionDomain = "leader";
		private String[] electionPeerHosts = new String[0];
		private int[] electionPeerPorts = new int[0];
		private int[] electionPeerIds = new int[0];
		private long electionHeartbeatTimeoutMs = 3000;
		private String monitoringHost = "127.0.0.1";
		private int monitoringPort = 12000;

		public Builder componentId(String componentId) {
			this.componentId = componentId;
			return this;
		}

		public Builder host(String host) {
			this.host = host;
			return this;
		}

		public Builder port(int port) {
			this.port = port;
			return this;
		}

		public Builder dnsHost(String dnsHost) {
			this.dnsHost = dnsHost;
			return this;
		}

		public Builder dnsPort(int dnsPort) {
			this.dnsPort = dnsPort;
			return this;
		}

		public Builder domain(String domain) {
			this.domain = domain;
			return this;
		}

		public Builder electionId(int electionId) {
			this.electionId = electionId;
			return this;
		}

		public Builder electionType(String electionType) {
			this.electionType = electionType;
			return this;
		}

		public Builder electionPort(int electionPort) {
			this.electionPort = electionPort;
			return this;
		}

		public Builder electionDomain(String electionDomain) {
			this.electionDomain = electionDomain;
			return this;
		}

		public Builder electionPeerHosts(String[] hosts) {
			this.electionPeerHosts = hosts;
			return this;
		}

		public Builder electionPeerPorts(int[] ports) {
			this.electionPeerPorts = ports;
			return this;
		}

		public Builder electionPeerIds(int[] ids) {
			this.electionPeerIds = ids;
			return this;
		}

		public Builder electionHeartbeatTimeoutMs(long ms) {
			this.electionHeartbeatTimeoutMs = ms;
			return this;
		}

		public Builder monitoringHost(String host) {
			this.monitoringHost = host;
			return this;
		}

		public Builder monitoringPort(int port) {
			this.monitoringPort = port;
			return this;
		}

		/**
		 * Parses peers from a comma-separated string format:
		 * "host1:port1:id1,host2:port2:id2"
		 */
		public Builder peersFromString(String peers) {
			if (peers == null || peers.isBlank()) {
				this.electionPeerHosts = new String[0];
				this.electionPeerPorts = new int[0];
				this.electionPeerIds = new int[0];
				return this;
			}
			String[] peerArray = peers.split(",");
			this.electionPeerHosts = new String[peerArray.length];
			this.electionPeerPorts = new int[peerArray.length];
			this.electionPeerIds = new int[peerArray.length];
			for (int i = 0; i < peerArray.length; i++) {
				String[] parts = peerArray[i].trim().split(":");
				this.electionPeerHosts[i] = parts[0];
				this.electionPeerPorts[i] = Integer.parseInt(parts[1]);
				this.electionPeerIds[i] = parts.length > 2 ? Integer.parseInt(parts[2]) : i + 1;
			}
			return this;
		}

		public BrokerConfig build() {
			return new BrokerConfig(
					componentId, host, port, dnsHost, dnsPort, domain,
					electionId, electionType, electionPort, electionDomain,
					electionPeerHosts, electionPeerPorts, electionPeerIds,
					electionHeartbeatTimeoutMs, monitoringHost, monitoringPort);
		}
	}
}
