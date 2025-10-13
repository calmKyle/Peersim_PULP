package peersim.PULP;

import peersim.config.Configuration;
import peersim.core.*;

import java.math.BigInteger;
import java.util.*;

/**
 * Minimal distribution that assigns a NodeId to every peer and subscribes it
 * to the (few) broadcast topics – no shard-level custody, just vanilla PULP.
 */
public class CustomDistribution implements Control {

    /* ------------------------------ cfg keys ------------------------------ */
    private static final String PAR_PROT = "protocol";   // PulpProtocol pid
    private static final String PAR_HB   = "hbprot";     // HeartbeatManager pid

    /* ------------------------------ params -------------------------------- */
    private static final int     NUMBER_OF_TOPICS = Configuration.getInt ("NUMBER_OF_TOPICS", 1);
    private static final double  MALICIOUS_RATE   = Configuration.getDouble("MALICIOUS_RATE", 0.05);
    final int rcCfg = Configuration.getInt("NUMBER_OF_ROWS_AND_COLS_IN_A_TOPIC", 2);

    /* ------------------------------ state --------------------------------- */
    private final int gossipPID;
    private final UniformRandomGenerator idGen = new UniformRandomGenerator(160, CommonState.r);
    private static final Random R = CommonState.r;

    public  static final Map<BigInteger, Node>  networkNodes = new LinkedHashMap<>();
    public  static final Map<String,   Topic>   topics       = new LinkedHashMap<>(NUMBER_OF_TOPICS);
    public  static Node blockProposerNode;   // picked once at t = 0


    public static Block block = new Block(
            Configuration.getInt("NUMBER_OF_ROWS"),
            Configuration.getInt("NUMBER_OF_COLUMNS"));

    private final String  prefix;
    private final boolean DEBUG = Configuration.getBoolean("DEBUG_GOSSIPSUB", false);
    private int estimateNetworkSize() {
        // cheap fallback: use current overlay size – good enough for simulation
        return Configuration.getInt("NUMBER_OF_VALIDATORS", 16384);
    }

    /* --------------------------------------------------------------------- */
    public CustomDistribution(String prefix) {
        this.prefix    = prefix;
        this.gossipPID = Configuration.getPid(prefix+'.'+PAR_PROT);
    }



    /* --------------------------------------------------------------------- */
    @Override
    public boolean execute() {
        /* randomly elect a block proposer */
        int proposerIdx = R.nextInt(estimateNetworkSize());

        /* iterate over every PeerSim node */
        for (int i = 0; i < estimateNetworkSize(); i++) {
            Node n         = Network.get(i);
            BigInteger id  = idGen.generate();
            PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);

            p.setNodeId(id);

            networkNodes.put(id, n);

            /* 2.4 roles */
            boolean proposer = (i == proposerIdx);
            p.setBlockProposerNode(proposer);
            p.setMaliciousNode(R.nextDouble() < MALICIOUS_RATE);

            if (proposer) {
                blockProposerNode = n;
                System.out.println("Block Producer node is: " + n);
            }

            if (DEBUG)
                System.out.printf("[CustomDistribution] idx=%d id=%s proposer=%b malicious=%b%n",
                        i, id.toString(16), proposer, p.isMaliciousNode());
        }

        /* create ≤ NUMBER_OF_TOPICS broadcast topics */
        initTopics();

        /* subscribe every peer to every topic (simple but sufficient) */
        subscribeAll();

        /* build the initial mesh */
        new TopicBasedMesh(prefix).createTopicMesh();

        /* keep simulator running */
        return false;
    }

    /* --------------------------- helpers ---------------------------------- */
//    private void initTopics() {
//        for (int i = 1; i <= NUMBER_OF_TOPICS; i++) {
//            Topic t = new Topic("Topic-" + i);
//            topics.put(t.topicID, t);
//        }
//    }

    private void initTopics() {
        int n   = Network.size();
        int per = Configuration.getInt("NUMBER_OF_VALIDATORS_PER_TOPIC", 64);
//        int topicsWanted = Math.max(1, (int)Math.ceil(n / (double) per));
        int topicsWanted = NUMBER_OF_TOPICS;
        for (int i = 1; i <= topicsWanted; i++) {
            Topic t = new Topic("Topic-" + i);
            topics.put(t.topicID, t);
        }
    }


    // CustomDistribution.java
//    private void subscribeAll() {
//        final int targetPerTopic =
//                Configuration.getInt("NUMBER_OF_VALIDATORS_PER_TOPIC", 64);
//
//        // deterministic order for reproducibility
//        List<Node> all = new ArrayList<>(networkNodes.values());
//        // (optional) shuffle for random groupings
//        Collections.shuffle(all, CommonState.r);
//
//        int idx = 0;
//        for (Topic t : topics.values()) {
//            int assigned = 0;
//            while (assigned < targetPerTopic && !all.isEmpty()) {
//                Node n = all.get(idx % all.size());
//                idx++; assigned++;
//
//                PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);
//
//                if (!p.isSubscribedToTopic(t)) {
//                    p.subscribeTopic(t);
//                    p.localMesh .putIfAbsent(t.topicID, new HashSet<>());
//                    p.gossipMesh.putIfAbsent(t.topicID, new HashSet<>());
//                }
//                t.addMember(n);
//            }
//        }
//
//        // If NETWORK_SIZE > topics * targetPerTopic, assign leftovers round-robin
//        int membersTotal = topics.values().stream().mapToInt(tp -> tp.getMembers().size()).sum();
//        if (membersTotal < Network.size()) {
////            Iterator<Topic> ring = Iterators.cycle(topics.values());
//            for (Node n : networkNodes.values()) {
//                boolean alreadyInSome = false;
//                for (Topic t : topics.values()) {
//                    if (t.getMembers().contains(n)) { alreadyInSome = true; break; }
//                }
//                if (!alreadyInSome) {
//                    PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);
//                    for (Topic t : topics.values()) {
//                        if (!p.isSubscribedToTopic(t)) {
//                            p.subscribeTopic(t);
//                            p.localMesh .put(t.topicID, new HashSet<>());
//                            p.gossipMesh.put(t.topicID, new HashSet<>());
//                        }
//                        t.addMember(n);
//                    }
//                }
////                if (!alreadyInSome && ring.hasNext()) {
////                    Topic t = ring.next();
////                    PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);
////                    p.subscribeTopic(t);
////                    p.localMesh .putIfAbsent(t.topicID, new HashSet<>());
////                    p.gossipMesh.putIfAbsent(t.topicID, new HashSet<>());
////                    t.addMember(n);
////                }
//            }
//        }
//    }

private void subscribeAll() {
    final int targetPerTopic =
            Configuration.getInt("NUMBER_OF_VALIDATORS_PER_TOPIC", 64);

    // Use a list of nodes that have not yet been assigned to any topic.
    List<Node> unassignedNodes = new ArrayList<>(networkNodes.values());
    Collections.shuffle(unassignedNodes, CommonState.r);

    // 1. Assign the target number of validators to each topic
    for (Topic t : topics.values()) {
        int assigned = 0;
        Iterator<Node> it = unassignedNodes.iterator();
        while (it.hasNext() && assigned < targetPerTopic) {
            Node n = it.next();
            PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);

            p.subscribeTopic(t);
            p.localMesh.putIfAbsent(t.topicID, new HashSet<>());
            p.gossipMesh.putIfAbsent(t.topicID, new HashSet<>());
            t.addMember(n);

            it.remove(); // Remove the node from the unassigned list
            assigned++;
        }
    }

    // 2. Distribute any remaining unassigned nodes one by one (round-robin)
    if (!unassignedNodes.isEmpty()) {
        List<Topic> topicList = new ArrayList<>(topics.values());
        int topicIndex = 0;

        for (Node n : unassignedNodes) {
            // Assign the node to the next topic in the list
            Topic t = topicList.get(topicIndex % topicList.size());
            PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);

            if (!p.isSubscribedToTopic(t)) {
                p.subscribeTopic(t);
                p.localMesh.putIfAbsent(t.topicID, new HashSet<>());
                p.gossipMesh.putIfAbsent(t.topicID, new HashSet<>());
            }
            t.addMember(n);

            topicIndex++; // Move to the next topic for the next node
        }
    }
}


//    private void subscribeAll() {
//        for (Node n : networkNodes.values()) {
//            PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);
//
//            for (Topic t : topics.values()) {
//                if (!p.isSubscribedToTopic(t)) {
//                    p.subscribeTopic(t);
//                    p.localMesh .put(t.topicID, new HashSet<>());
//                    p.gossipMesh.put(t.topicID, new HashSet<>());
//                }
//                t.addMember(n);
//            }
//        }
//    }


}
