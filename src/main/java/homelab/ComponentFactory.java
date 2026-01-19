package homelab;

import homelab.broker.Broker;
import homelab.config.BrokerConfig;
import homelab.config.DNSServerConfig;
import homelab.config.MonitoringServerConfig;
import homelab.dns.DNSServer;
import homelab.monitoring.MonitoringServer;

/**
 * Factory class for creating server components.
 * Provides methods to create DNS servers, brokers, and monitoring servers
 * with configuration from various sources.
 */
public class ComponentFactory {

    /**
     * Creates a DNS server with default configuration.
     *
     * @return a new DNSServer instance
     */
    public static DNSServer createDNSServer() {
        return new DNSServer(DNSServerConfig.defaults());
    }

    /**
     * Creates a DNS server with the specified configuration.
     *
     * @param config the DNS server configuration
     * @return a new DNSServer instance
     */
    public static DNSServer createDNSServer(DNSServerConfig config) {
        return new DNSServer(config);
    }

    /**
     * Creates a DNS server with configuration from environment variables.
     *
     * @return a new DNSServer instance
     */
    public static DNSServer createDNSServerFromEnv() {
        return new DNSServer(DNSServerConfig.fromEnv());
    }

    /**
     * Creates a broker with default configuration.
     *
     * @return a new Broker instance
     */
    public static Broker createBroker() {
        return new Broker(BrokerConfig.defaults());
    }

    /**
     * Creates a broker with the specified configuration.
     *
     * @param config the broker configuration
     * @return a new Broker instance
     */
    public static Broker createBroker(BrokerConfig config) {
        return new Broker(config);
    }

    /**
     * Creates a broker with configuration from environment variables.
     *
     * @return a new Broker instance
     */
    public static Broker createBrokerFromEnv() {
        return new Broker(BrokerConfig.fromEnv());
    }

    /**
     * Creates a monitoring server with default configuration.
     *
     * @return a new MonitoringServer instance
     */
    public static MonitoringServer createMonitoringServer() {
        return new MonitoringServer(MonitoringServerConfig.defaults());
    }

    /**
     * Creates a monitoring server with the specified configuration.
     *
     * @param config the monitoring server configuration
     * @return a new MonitoringServer instance
     */
    public static MonitoringServer createMonitoringServer(MonitoringServerConfig config) {
        return new MonitoringServer(config);
    }

    /**
     * Creates a monitoring server with configuration from environment variables.
     *
     * @return a new MonitoringServer instance
     */
    public static MonitoringServer createMonitoringServerFromEnv() {
        return new MonitoringServer(MonitoringServerConfig.fromEnv());
    }
}
