package homelab.config;

/**
 * Configuration record for the DNS Server.
 *
 * @param port the port the DNS server listens on
 */
public record DNSServerConfig(int port) {

    /**
     * Creates a DNSServerConfig with default values.
     *
     * @return a new DNSServerConfig with default port 10000
     */
    public static DNSServerConfig defaults() {
        return new DNSServerConfig(10000);
    }

    /**
     * Creates a DNSServerConfig from environment variables or defaults.
     *
     * @return a new DNSServerConfig
     */
    public static DNSServerConfig fromEnv() {
        int port = Integer.parseInt(System.getenv().getOrDefault("DNS_PORT", "10000"));
        return new DNSServerConfig(port);
    }
}
