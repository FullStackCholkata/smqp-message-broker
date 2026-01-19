package homelab.broker;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Represents a message exchange that routes messages to queues based on binding
 * keys.
 * Supports fanout, direct, and topic exchange types.
 */
class Exchange {
	final String type;
	private final ConcurrentHashMap<String, TrieNode> root = new ConcurrentHashMap<>();

	// Static because we dont need access to instance variables from Exchange
	private static class TrieNode {
		// The segment of the current node, bound to subsegments that follow
		final ConcurrentHashMap<String, TrieNode> children = new ConcurrentHashMap<>();

		// The queues bound at this exact path
		// It creates a new thread-safe set from a ConcurrentHashMap
		// where the keys are the queue names and the values are just dummy Booleans
		// to satisfy the Map interface.
		final Set<String> queues = ConcurrentHashMap.newKeySet();
	}

	public Exchange(String type) {
		this.type = type;
	}

	// Adds a new queue to the Trie
	public synchronized void bind(String queueName, String bindingKey) {
		// Splits with limit -1 to keep trailing empty segments
		// eg: "a.b." -> ["a", "b", ""]
		String[] segments = bindingKey.isEmpty() ? new String[] { "" } : bindingKey.split("\\.", -1);

		// Starts at the root of the Trie
		ConcurrentHashMap<String, TrieNode> current = root;
		TrieNode node = null;
		for (String segment : segments) {
			// It adds a new segment node if it does not yet exist
			// If it exists, computeIfAbsent returns it
			node = current.computeIfAbsent(segment, k -> new TrieNode());

			// We go down to the children of this node to add the next segment
			current = node.children;
		}

		// Adds the queue at the node of the final segment of 'bindingKey'
		if (node != null) {
			node.queues.add(queueName);
		}
	}

	// Finds matching queues for given routing key
	public Set<String> route(String routingKey) {
		Set<String> result = new HashSet<>();
		String[] segments = routingKey.isEmpty() ? new String[] { "" } : routingKey.split("\\.", -1);
		switch (type) {
			case "fanout":
				collectAllQueues(root, result);
				break;

			// 'direct' and 'default' have the same implementation
			case "direct":
			case "default":
				exactMatch(segments, result);
				break;

			case "topic":
				patternMatch(root, segments, 0, result);
				break;
		}
		return result;
	}

	// Recursively goes down all nodes to collect all queues
	private void collectAllQueues(ConcurrentHashMap<String, TrieNode> nodes, Set<String> result) {
		for (TrieNode node : nodes.values()) {
			result.addAll(node.queues);
			collectAllQueues(node.children, result);
		}
	}

	private void exactMatch(String[] segments, Set<String> result) {
		ConcurrentHashMap<String, TrieNode> current = root;
		TrieNode node = null;
		for (String segment : segments) {
			// Selects the next node with the matching segment
			node = current.get(segment);

			// Returns if the segment path does not exist
			if (node == null)
				return;
			current = node.children;
		}
		if (node != null) {
			result.addAll(node.queues);
		}
	}

	// Recursively matches routing key segments with wildcards, keeping track using
	// an index
	private void patternMatch(ConcurrentHashMap<String, TrieNode> nodes, String[] segments, int index,
			Set<String> result) {

		// Base case: We have processed all segments of the routing key
		if (index == segments.length) {
			// Checks for # that matches zero remaining words.
			// eg: Binding "stock.#" matches routing key "stock".
			// We are at the end of "stock", and the next node in the Trie is "#".
			// Since "#" can match zero words, we must include queues bound to "stock.#".
			TrieNode hashNode = nodes.get("#");
			if (hashNode != null) {
				result.addAll(hashNode.queues);
			}
			return;
		}

		String segment = segments[index];

		// Exact segment match
		// We look for a child node that matches the current segment exactly.
		TrieNode exactNode = nodes.get(segment);
		if (exactNode != null) {

			// If this is the last segment of the routing key,
			// then we have found a complete match.
			// We add all queues bound to this path.
			if (index == segments.length - 1) {
				result.addAll(exactNode.queues);
			}
			// Continues matching the rest of the routing key against the children of this
			// node.
			// We have to continue matching even after the last segment, because of possible
			// trailing # wildcards.
			patternMatch(exactNode.children, segments, index + 1, result);
		}

		// * wildcard (matches exactly one non-empty word)
		TrieNode starNode = nodes.get("*");
		if (starNode != null && !segment.isEmpty()) {
			// If we are at the last segment of the routing key, "*" matches it.
			// So we add all queues bound to this "*" path.
			if (index == segments.length - 1) {
				result.addAll(starNode.queues);
			}
			// Continues matching the rest of the routing key against the children of the
			// "*" node.
			patternMatch(starNode.children, segments, index + 1, result);
		}

		// # wildcard (matches zero or more words)
		TrieNode hashNode = nodes.get("#");
		if (hashNode != null) {
			// Since "#" matches zero or more words, it matches the current state
			// immediately.
			// So we add all queues bound to this "#" path.
			result.addAll(hashNode.queues);

			// We try to resume matching from the "#" node's children with:
			// - The current segment (index) -> effectively treating "#" as matching 0 words
			// before continuing
			// - The next segment (index + 1) -> treating "#" as matching 1 word
			// - The segment after that -> treating "#" as matching 2 words, etc.
			for (int i = index; i <= segments.length; i++) {
				patternMatch(hashNode.children, segments, i, result);
			}
		}
	}
}
