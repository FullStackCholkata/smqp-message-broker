package homelab.config;

/**
 * Configuration record for the Monitoring Server.
 *
 * @param monitoringPort the UDP port the monitoring server listens on for
 *                       broker data
 * @param adminPort      the TCP port for admin client connections
 */
public record MonitoringServerConfig(int monitoringPort, int adminPort) {

	/**
	 * Creates a MonitoringServerConfig with default values.
	 *
	 * @return a new MonitoringServerConfig with default ports
	 */
	public static MonitoringServerConfig defaults() {
		return new MonitoringServerConfig(12000, 12001);
	}

	/**
	 * Creates a MonitoringServerConfig from environment variables or defaults.
	 *
	 * @return a new MonitoringServerConfig
	 */
	public static MonitoringServerConfig fromEnv() {
		int port = Integer.parseInt(System.getenv().getOrDefault("MONITORING_PORT", "12000"));
		int adminPort = Integer.parseInt(System.getenv().getOrDefault("MONITORING_ADMIN_PORT", "12001"));
		return new MonitoringServerConfig(port, adminPort);
	}
}
