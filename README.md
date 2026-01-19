# Message Broker

A distributed message broker system with DNS discovery, monitoring, and leader election support.

## Features

- **DNS Server**: Service discovery for broker name resolution
- **Message Broker**: AMQP-inspired message broker supporting:
  - Multiple exchange types (default, direct, fanout, topic)
  - Queue bindings with routing keys
  - Publish/subscribe messaging patterns
- **Monitoring Server**: UDP-based monitoring for message statistics
- **Leader Election**: Pluggable election algorithms:
  - Ring Election
  - Bully Election
  - Raft Consensus
- **Interactive Client**: CLI client with publisher and subscriber modes

## Requirements

- Java 25 or later (uses virtual threads)
- Maven 3.8+

## Building

```bash
mvn clean package
```

This creates an executable JAR at `target/message-broker-1.0.0.jar`.

## Quick Start

### 1. Start DNS Server
```bash
java -jar target/message-broker-1.0.0.jar dns
```

### 2. Start a Named Broker
```bash
java -jar target/message-broker-1.0.0.jar broker --name=alpha
```

### 3. Start a Subscriber
```bash
java -jar target/message-broker-1.0.0.jar sub --broker=alpha --queue=chat
```

### 4. Start a Publisher
```bash
java -jar target/message-broker-1.0.0.jar pub --broker=alpha --queue=chat
```

Now type messages in the publisher terminal - they appear in the subscriber!

## Example Setup

Here's a complete example with all components running. Open 5 terminals:

**Terminal 1 - DNS Server:**
```bash
java -jar target/message-broker-1.0.0.jar dns
```
```
DNS Server started on UDP port 10000
```

**Terminal 2 - Monitoring Server:**
```bash
java -jar target/message-broker-1.0.0.jar monitoring
```
```
Monitoring Server listening on UDP port 12000
Admin server listening on TCP port 12001
```

**Terminal 3 - Broker:**
```bash
java -jar target/message-broker-1.0.0.jar broker --name=alpha --broker-port=20001
```
```
Broker 'alpha' registered with DNS
Broker started on port 20001
```

**Terminal 4 - Subscriber (Alice):**
```bash
java -jar target/message-broker-1.0.0.jar sub --broker=alpha --queue=chat
```
```
Resolved broker 'alpha' via DNS: 127.0.0.1:20001
Connected to broker at 127.0.0.1:20001
Subscribed to queue 'chat'. Waiting for messages...
```

**Terminal 5 - Publisher (Bob):**
```bash
java -jar target/message-broker-1.0.0.jar pub --broker=alpha --queue=chat
```
```
Resolved broker 'alpha' via DNS: 127.0.0.1:20001
Connected to broker at 127.0.0.1:20001
Publisher mode. Type messages to send to 'chat':
> Hello Alice!
> How are you today?
```

**Alice's terminal shows:**
```
[chat] Hello Alice!
[chat] How are you today?
```

**Terminal 6 - Admin CLI (optional):**
```bash
java -jar target/message-broker-1.0.0.jar admin
```
```
Connected to monitoring server at 127.0.0.1:12001
Type 'help' for available commands.
admin> live
Starting live mode... (type 'stop' to exit)
[14:32:15] Broker 'alpha' (127.0.0.1:20001) is processing a message
[14:32:17] Broker 'alpha' (127.0.0.1:20001) is processing a message
stop
Live mode ended.
admin> stats
=== Monitoring Statistics ===
Total messages: 2

Broker 'alpha' @ 127.0.0.1:20001 (2 messages)
  chat: 2
```

## Running

### Server Components

```bash
# DNS Server
java -jar target/message-broker-1.0.0.jar dns --dns-port=10000

# Monitoring Server
java -jar target/message-broker-1.0.0.jar monitoring --monitoring-port=12000

# Named Broker
java -jar target/message-broker-1.0.0.jar broker --name=alpha --broker-port=20000

# All components together
java -jar target/message-broker-1.0.0.jar all
```

### Client Components

```bash
# Interactive client
java -jar target/message-broker-1.0.0.jar client --broker=alpha

# Publisher mode
java -jar target/message-broker-1.0.0.jar pub --broker=alpha --queue=news

# Subscriber mode
java -jar target/message-broker-1.0.0.jar sub --broker=alpha --queue=news --binding=news

# Admin client (monitoring statistics and live activity)
java -jar target/message-broker-1.0.0.jar admin
```

### Interactive Client Example

```bash
java -jar target/message-broker-1.0.0.jar client --broker=alpha
```
```
Resolved broker 'alpha' via DNS: 127.0.0.1:20001
Connected to broker at 127.0.0.1:20001
Type 'help' for available commands.

> exchange direct notifications
Declared exchange 'notifications' (direct)

> queue alerts
Declared queue 'alerts'

> bind critical
Bound queue 'alerts' to exchange 'notifications' with key 'critical'

> publish critical Server is down!
Published message to 'critical'

> subscribe
Subscribed to 'alerts'. Waiting for messages... (type 'stop' to exit)
[alerts] Server is down!
stop

> exit
Disconnected.
```

### Server Options

| Option | Description | Default |
|--------|-------------|---------|
| `--name=NAME` | Broker name for DNS registration | broker\<id\> |
| `--dns-port=PORT` | DNS server port | 10000 |
| `--broker-port=PORT` | Broker server port | 20000 |
| `--monitoring-port=PORT` | Monitoring UDP port | 12000 |
| `--admin-port=PORT` | Monitoring admin TCP port | 12001 |
| `--election=TYPE` | Election algorithm (ring, bully, raft, none) | none |
| `--id=ID` | Broker election ID | 1 |
| `--peers=PEERS` | Comma-separated peer list (host:port:id,...) | "" |

### Client Options

| Option | Description | Default |
|--------|-------------|---------|
| `--broker=NAME` | Broker name to connect to (resolved via DNS) | *required* |
| `--dns-host=HOST` | DNS server host | 127.0.0.1 |
| `--dns-port=PORT` | DNS server port | 10000 |
| `--monitoring-host=HOST` | Monitoring server host (for admin) | 127.0.0.1 |
| `--admin-port=PORT` | Monitoring admin port (for admin) | 12001 |
| `--exchange-type=TYPE` | Exchange type | default |
| `--exchange=NAME` | Exchange name | default |
| `--queue=NAME` | Queue name | messages |
| `--binding=KEY` | Binding/routing key | messages |

## Interactive Client Commands (SMQP Protocol)

When running in interactive client mode, these commands are available:

| Command | Description |
|---------|-------------|
| `exchange <type> <name>` | Declare an exchange (types: default, direct, fanout, topic) |
| `queue <name>` | Declare a queue (auto-binds to default exchange) |
| `bind <binding-key>` | Bind current queue to current exchange with key |
| `publish <key> <message>` | Publish a message with routing key |
| `subscribe` | Subscribe to current queue (blocks, type 'stop' to end) |
| `exit` | Disconnect from broker |

## Admin Client Commands

When running in admin mode, these commands are available:

| Command | Description |
|---------|-------------|
| `stats` | Show statistics for all brokers |
| `stats <name>` | Show statistics for a specific broker |
| `brokers` | List all known brokers with message counts |
| `total` | Show total message count across all brokers |
| `live` | Stream live broker activity (type 'stop' to end) |
| `reset` | Reset all statistics |
| `exit` | Disconnect from monitoring server |

### Live Mode

The `live` command shows real-time broker activity with both name and address:
```
admin> live
Starting live mode... (type 'stop' to exit)
[14:32:15] Broker 'alpha' (127.0.0.1:20001) is processing a message
[14:32:17] Broker 'alpha' (127.0.0.1:20001) is processing a message
[14:32:19] Broker 'beta' (127.0.0.1:20002) is processing a message
stop
Live mode ended.
```

### Stats Output

The `stats` command shows statistics with broker addresses:
```
admin> stats
=== Monitoring Statistics ===
Total messages: 42

Broker 'alpha' @ 127.0.0.1:20001 (30 messages)
  chat: 25
  news: 5

Broker 'beta' @ 127.0.0.1:20002 (12 messages)
  chat: 12
```

### Exchange Types

| Type | Routing Behavior |
|------|------------------|
| `default` | Routes to queue matching routing key exactly |
| `direct` | Routes to queues bound with exact matching key |
| `fanout` | Broadcasts to all bound queues (ignores routing key) |
| `topic` | Pattern matching with wildcards (`*` = one word, `#` = zero or more) |

### Interactive Session Example

```bash
# Terminal 1: Start subscriber
$ java -jar message-broker.jar client --broker=alpha
broker> exchange direct logs
< ok
broker> queue error-logs
< ok
broker> bind error
< ok
broker> subscribe
Subscribed. Messages will appear below.

# Terminal 2: Start publisher
$ java -jar message-broker.jar client --broker=alpha
broker> exchange direct logs
< ok
broker> queue error-logs
< ok
broker> publish error Something went wrong!
< ok
```

## Cluster Example with Election

Run a 3-broker cluster with bully election:

```bash
# Terminal 1: DNS
java -jar target/message-broker-1.0.0.jar dns

# Terminal 2: Broker alpha (ID 1)
java -jar target/message-broker-1.0.0.jar broker --name=alpha --broker-port=20001 --id=1 \
  --election=bully --peers=127.0.0.1:30002:2,127.0.0.1:30003:3

# Terminal 3: Broker beta (ID 2)
java -jar target/message-broker-1.0.0.jar broker --name=beta --broker-port=20002 --id=2 \
  --election=bully --peers=127.0.0.1:30001:1,127.0.0.1:30003:3

# Terminal 4: Broker gamma (ID 3 - will become leader)
java -jar target/message-broker-1.0.0.jar broker --name=gamma --broker-port=20003 --id=3 \
  --election=bully --peers=127.0.0.1:30001:1,127.0.0.1:30002:2

# Terminal 5: Subscriber
java -jar target/message-broker-1.0.0.jar sub --broker=alpha --queue=chat

# Terminal 6: Publisher
java -jar target/message-broker-1.0.0.jar pub --broker=alpha --queue=chat
```

## Protocol Reference

### DNS Server Protocol (SDP)

```
# Connect: telnet localhost 10000
# Greeting: ok SDP

register <name> <ip:port>    # Register a service
> ok

resolve <name>               # Resolve a service name
> 127.0.0.1:20000

unregister <name>            # Remove registration
> ok

exit                         # Disconnect
> ok bye
```

### Broker Protocol (SMQP)

```
# Connect: telnet localhost 20000
# Greeting: ok SMQP

exchange <type> <name>       # Declare exchange
> ok

queue <name>                 # Declare queue
> ok

bind <binding-key>           # Bind queue to exchange
> ok

publish <key> <message>      # Publish message
> ok

subscribe                    # Subscribe (streaming)
> ok
> message1
> message2
stop                         # Stop subscription
> ok

exit                         # Disconnect
> ok bye
```

## Architecture

```
┌─────────────────┐     ┌──────────────────┐     ┌───────────────────┐
│   DNS Server    │◄────│     Broker       │────►│ Monitoring Server │
│   (TCP:10000)   │     │   (TCP:20000)    │     │    (UDP:12000)    │
└─────────────────┘     └──────────────────┘     └───────────────────┘
        ▲                       │
        │                       │ Election
        │ resolve               ▼
        │               ┌──────────────┐
┌───────┴───────┐       │    Peers     │
│    Clients    │       │ (TCP:30000+) │
│  (pub / sub)  │       └──────────────┘
└───────────────┘
```

## License

MIT
