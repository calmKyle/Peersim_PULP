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

    /* ------------------------------ state --------------------------------- */
    private final int gossipPID;
    private final int hbPID;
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

    /* --------------------------------------------------------------------- */
    public CustomDistribution(String prefix) {
        this.prefix    = prefix;
        this.gossipPID = Configuration.getPid(prefix+'.'+PAR_PROT);
        this.hbPID     = Configuration.getPid(prefix+'.'+PAR_HB);
    }



    /* --------------------------------------------------------------------- */
    @Override
    public boolean execute() {
        /* randomly elect a block proposer */
        int proposerIdx = R.nextInt(Network.size());

        /* iterate over every PeerSim node */
        for (int i = 0; i < Network.size(); i++) {
            Node n         = Network.get(i);
            BigInteger id  = idGen.generate();
            PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);

            /* 2.1 give it a stable NodeId */
            p.setNodeId(id);

            /* 2.2 plug in its pre-instantiated HeartbeatManager */
            HeartbeatManager hb = (HeartbeatManager) n.getProtocol(hbPID);
            if (hb == null)
                throw new IllegalStateException("HeartbeatManager protocol not found; check your .ini");

            p.setHeartbeatManager(hb);

            /* 2.3 remember the node for later look-ups */
            networkNodes.put(id, n);

            /* 2.4 roles */
            boolean proposer = (i == proposerIdx);
            p.setBlockProposerNode(proposer);
            p.setMaliciousNode(R.nextDouble() < MALICIOUS_RATE);

            if (proposer)
                blockProposerNode = n;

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
    private void initTopics() {
        for (int i = 1; i <= NUMBER_OF_TOPICS; i++) {
            Topic t = new Topic("Topic-" + i);
            topics.put(t.topicID, t);
        }
    }

    private void subscribeAll() {
        for (Node n : networkNodes.values()) {
            PulpProtocol p = (PulpProtocol) n.getProtocol(gossipPID);

            for (Topic t : topics.values()) {
                if (!p.isSubscribedToTopic(t)) {
                    p.subscribeTopic(t);
                    p.localMesh .put(t.topicID, new HashSet<>());
                    p.gossipMesh.put(t.topicID, new HashSet<>());
                }
                t.addMember(n);
            }
        }
    }
}
