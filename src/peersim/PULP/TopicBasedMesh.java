package peersim.PULP;

import peersim.config.Configuration;
import peersim.core.CommonState;
import peersim.core.Node;

import java.math.BigInteger;
import java.util.*;

public class TopicBasedMesh {
    private static final String PAR_PROT = "protocol";
    private final int gossipProtocolID;

    private static final boolean FULL_TOPIC_CLIQUE =
            Configuration.getBoolean("FULL_TOPIC_CONNECT", true);

    public TopicBasedMesh(String prefix) {
        this.gossipProtocolID = Configuration.getPid(prefix + "." + PAR_PROT);
    }

    /**
     * Creates a structured GossipSub mesh for each topic.
     */
    public void createTopicMesh() {
        for (Topic curTopic : CustomDistribution.topics.values()) {
            List<Node> topicNodes = new ArrayList<>(curTopic.getMembers());
            if (topicNodes.isEmpty()) continue;

            // Ensure everyone has maps
            for (Node node : topicNodes) {
                PulpProtocol curNode = (PulpProtocol) node.getProtocol(gossipProtocolID);
                curNode.meshPeersByTopic.putIfAbsent(curTopic.topicID, new HashSet<>());
                curNode.gossipMesh.putIfAbsent(curTopic.topicID, new HashSet<>());
            }

            if (FULL_TOPIC_CLIQUE) {
                // Connect all pairs
                for (int i = 0; i < topicNodes.size(); i++) {
                    PulpProtocol a = (PulpProtocol) topicNodes.get(i).getProtocol(gossipProtocolID);
                    for (int j = i + 1; j < topicNodes.size(); j++) {
                        PulpProtocol b = (PulpProtocol) topicNodes.get(j).getProtocol(gossipProtocolID);
                        a.meshPeersByTopic.get(curTopic.topicID).add(b.getNodeId());
                        b.meshPeersByTopic.get(curTopic.topicID).add(a.getNodeId());
                        // Mirror into gossipMesh if you also use it in routing
                        a.gossipMesh.get(curTopic.topicID).add(b.getNodeId());
                        b.gossipMesh.get(curTopic.topicID).add(a.getNodeId());
                    }
                }
            } else {
                // Old behavior: partial mesh up to fanout
                for (Node node : topicNodes) {
                    PulpProtocol curNode = (PulpProtocol) node.getProtocol(gossipProtocolID);
                    connectPeers(curNode, topicNodes, curTopic.topicID);
                }
            }
        }
    }
//    public void createTopicMesh() {
//        System.out.println("Initializing PULP mesh for topics...");
//
//        for (Map.Entry<String, Topic> topicEntry : CustomDistribution.topics.entrySet()) {
//            Topic curTopic = topicEntry.getValue();
//            if (curTopic.getMembers().size() <= 1) {
//                continue; // No need to form a network with only one or no member.
//            }
//
//            Set<BigInteger> topicMemberSet = new HashSet<>();
//            List<Node> topicNodes = new ArrayList<>(curTopic.getMembers());
//            Collections.shuffle(topicNodes, CommonState.r); // Randomize peer selection
//
//            // Assign members to the topic
//            for (Node node : curTopic.getMembers()) {
//                PulpProtocol curNode = (PulpProtocol) node.getProtocol(gossipProtocolID);
//                topicMemberSet.add(curNode.getNodeId());
//                curNode.setTopicMembersList(curTopic.topicID, topicMemberSet);
//
//                curNode.meshPeersByTopic.putIfAbsent(curTopic.topicID, new HashSet<>());
//                curNode.gossipMesh.putIfAbsent(curTopic.topicID, new HashSet<>());
//            }
//
//            // Form initial mesh connections
//            for (Node node : topicNodes) {
//                PulpProtocol curNode = (PulpProtocol) node.getProtocol(gossipProtocolID);
//                connectPeers(curNode, topicNodes, curTopic.topicID);
//            }
//        }
//    }

    /**
     * Connects peers within a topic based on GossipSub mesh constraints.
     */
    private void connectPeers(PulpProtocol node, List<Node> topicNodes, String topicID) {
        List<Node> shuffledPeers = new ArrayList<>(topicNodes);
        Collections.shuffle(shuffledPeers,CommonState.r); // Ensure random connections

        for (Node peerNode : shuffledPeers) {
            if (node.meshPeersByTopic.get(topicID).size() >= node.fanout) {
                break; // Stop if we've reached the desired number of peers
            }

            PulpProtocol peerProtocol = (PulpProtocol) peerNode.getProtocol(gossipProtocolID);
            if (peerProtocol.meshPeersByTopic.get(topicID).size() >= peerProtocol.fanout) {
                continue; // Skip if the peer has reached its limit
            }

            if (!node.getNodeId().equals(peerProtocol.getNodeId()) &&
                    !node.meshPeersByTopic.get(topicID).contains(peerProtocol.getNodeId())) {
                // Establish bi-directional connection
                node.meshPeersByTopic.get(topicID).add(peerProtocol.getNodeId());
                peerProtocol.meshPeersByTopic.get(topicID).add(node.getNodeId());
            }
        }
    }

    /**
     * Adds more peers to maintain the required mesh size.
     */
    public void addMorePeers(PulpProtocol node, String topicID, int count) {
        Topic topic = CustomDistribution.topics.get(topicID);
        List<Node> potentialPeers = new ArrayList<>(topic.getMembers());
        Collections.shuffle(potentialPeers);

        for (Node newPeer : potentialPeers) {
            if (count <= 0)
                break;

            PulpProtocol peerNode = (PulpProtocol) newPeer.getProtocol(gossipProtocolID);
            if (!peerNode.meshPeersByTopic.get(topicID).contains(node.getNodeId())) {
                // Establish bi-directional connection
                peerNode.meshPeersByTopic.get(topicID).add(node.getNodeId());
                node.meshPeersByTopic.get(topicID).add(peerNode.getNodeId());
                count--;
            }
        }
    }

    /**
     * Removes excess peers when a node's mesh size exceeds its degree.
     */
    public void removeExcessPeers(PulpProtocol node, String topicID, int count) {
        Iterator<BigInteger> iterator = node.meshPeersByTopic.get(topicID).iterator();
        while (iterator.hasNext() && count > 0) {
            iterator.next();
            iterator.remove();
            count--;
        }
    }
}
