package peersim.PULP;

import peersim.PULP.SimpleEvent;
import peersim.core.*;
import peersim.config.*;
import peersim.edsim.EDSimulator;
import peersim.transport.Transport;
import peersim.transport.UnreliableTransport;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static peersim.PULP.CustomDistribution.block;

/**
 * Vanilla PULP implementation: push (IHAVE) + adaptive pull (IWANT/DATA)
 * faithfully following Felber et al., Peer-to-Peer Networking and Applications 5(1), 2012.
 */
public class PulpProtocol implements Protocol, peersim.cdsim.CDProtocol, peersim.edsim.EDProtocol {



    /* ------------------------------------------------- static config keys */
    private static final String PAR_FANOUT   = "fanout";      // default 3
    private static final String PAR_COVERAGE = "coverage";
    private static final String PAR_TTL      = "ttl";         // default 3
    private static final String PAR_WINDOW   = "window";      // trading-window length
    private static final String PAR_PULL_MIN = "pullMin";     // ms
    private static final String PAR_PULL_MAX = "pullMax";     // ms
    private static final String PAR_ADJ_INT  = "adjustInt";   // ms
    private static final String PAR_TRANSP   = "transport";


    /* ───────────────────  slot timing  ────────────────────────── */
    private static final long SLOT_MS       = 4000;  // one slot = 4 seconds
    public static final long HALF_SLOT_MS  = 3999;

    /* ───────────────────  custom event types  ─────────────────── */
    public static final int EVT_SEED   = peersim.PULP.SimpleEvent.EVT_SEED;
    public static final int EVT_SAMPLE = peersim.PULP.SimpleEvent.EVT_SAMPLE;

    // ---- DAS window + TTL cap (configurable) ----
    private static final long DAS_WINDOW_MS =
            Configuration.getLong("protocol.pulp.das_window_ms", 4000);
    private static final int MAX_TTL_CAP =
            Configuration.getInt("protocol.pulp.max_ttl", 4);
    private static final int FIXED_TTL =
            Configuration.getInt("protocol.pulp.ttl", -1);

    // current block timing/state
    private long lastSeedStart   = Long.MIN_VALUE;   // when hop-0 started
    private long dasDeadlineAt   = Long.MIN_VALUE;   // lastSeedStart + DAS_WINDOW_MS
    private boolean pullStartedThisSlot = false;     // guard to broadcast pull once

    // ---- global IHAVE coverage tracking (per shard id) ----
    private static final Map<Long, BitSet> IHAVE_SEEN = new HashMap<>();
    private static final Object IHAVE_LOCK = new Object();
    // all shard-IDs seeded in the current slot (only maintained by block-proposer)
    private static final Set<Long> SLOT_CIDS = new HashSet<>();


    /* ------------------------------------------------------ analogous params */



    /* ------------------------------------------------------ final params */
    public final int  fanout, ttl, winSz;
    private final long pullMin, pullMax, adjustInt;
    private final int  tid;              // Transport pid
    private final double coverage;

    public boolean isDEBUG = false;
    private int pulpID = -1 ;

    private static int NUMBER_OF_ROWSCOLS_IN_A_TOPIC = Configuration.getInt("NUMBER_OF_ROWS_AND_COLS_IN_A_TOPIC", 16);
    private static int NUMBER_OF_VALIDATORS_PER_TOPIC = Configuration.getInt("NUMBER_OF_VALIDATORS_PER_TOPIC", 128);
    private static final int NUMBER_OF_ROW_OR_COLUMN_HOLDERS_PER_TOPIC =
            Configuration.getInt("ROW_OR_COLUMN_HOLDERS_PER_TOPIC",
                    /* fallback: keep old heuristic */
                    (NUMBER_OF_ROWSCOLS_IN_A_TOPIC == 1)
                            ? NUMBER_OF_VALIDATORS_PER_TOPIC
                            : (int)Math.ceil((NUMBER_OF_VALIDATORS_PER_TOPIC / 2.0) /
                            Configuration.getInt("NUMBER_ROWS_OR_COLS_PER_TOPIC")));

    /* ── DEBUG/ANALYTICS ─────────────────────────────────────────── */
    private static final BitSet shardRecipients = new BitSet(); // 1 bit per node
    private static int        recipientsThisRound = 0;          // cache for speed
    private static final BitSet globalRecipients = new BitSet();   // survives
    private final        BitSet blockRecipients  = new BitSet();   // per-block
    private int newCustodiansThisBlock;

    // =================================== ANALYTICS & LOGGING ==================================
    // Add these fields to track bandwidth usage for the observer.
    public long bytesRx = 0;
    public long bytesTx = 0;

    // Add these public getter methods for the observer.
    public long getBytesRx() { return bytesRx; }
    public long getBytesTx() { return bytesTx; }

    // Make sure these fields and getters are present
    public Map<Long, Long> sampleArrivalTimeById = new HashMap<>();
    public Map<Long, Long> seedArrivalTimeById = new HashMap<>();
    public Map<Long, Long> getSampleArrivalTimeById() { return sampleArrivalTimeById; }
    public Map<Long, Long> getSeedArrivalTimeById() { return seedArrivalTimeById; }

    public List<Long> seedPartArrivalTimes = new ArrayList<>();
    public List<Long> seedPartRTTTimes = new ArrayList<>();
    public List<Long> sampleArrivalTimes = new ArrayList<>();
    public List<Long> sampleRTTTimes = new ArrayList<>();
    public List<Long> receivedShardIds = new ArrayList<>();
    private Map<Long, Long> iwantSentAt = new HashMap<>();

    public List<Long> getSeedPartArrivalTimes() { return seedPartArrivalTimes; }
    public List<Long> getSeedPartRTTTimes() { return seedPartRTTTimes; }
    public List<Long> getSampleArrivalTimes() { return sampleArrivalTimes; }
    public List<Long> getSampleRTTTimes() { return sampleRTTTimes; }




    /* ------------------------------------------------------Cache */
    private LinkedHashMap<Long, Message> messageCache = new LinkedHashMap<>();

    protected Map<String, Set<BigInteger>> meshPeersByTopic = new HashMap<>();
    protected Map<String, Set<BigInteger>> topicNodes = new HashMap<>();
    public void setTopicMembersList(String topicName, Set<BigInteger> members) {
        topicNodes.put(topicName, members);
    }


    /* ------------------------------------------------------val */
    public long totalDataTransmitted = 0;
    public long totalTransmissionTime = 0;

    /* ------------------------------------------------------ per-node state */
    private Set<Long>      history;        // all ids we ever saw
    private RingBuffer     tradingWindow;  // last winSz ids
    private Deque<Long>    missing;        // ids we know we lack
    private Map<Long,byte[]> localStore;   // id → payload (optional)

    private long pullPeriod, nextPull, lastAdjust;
    private long usefulPulls=0, uselessPulls=0, lastMissingCount=0;

    /* ------------------------------------------------------ helper fields */
    private BigInteger nodeId;
    public  void setNodeId(BigInteger id){ nodeId=id; }
    public  BigInteger getNodeId()      { return nodeId; }

    private HeartbeatManager heartbeatManager;
    public void setHeartbeatManager(HeartbeatManager hm) {
        this.heartbeatManager = hm;
    }

    /* ---------- topic-membership state --------------------------------- */
    /** Set of topic-IDs this peer is currently subscribed to. */
    private final Set<String> subscriptions = new HashSet<>();

    /** Paper’s two meshes (local view + gossip mesh) keyed by topic-ID. */
    public final Map<String, Set<BigInteger>> localMesh  = new HashMap<>();
    public final Map<String, Set<BigInteger>> gossipMesh = new HashMap<>();

    /* ---------- convenience helpers used by CustomDistribution --------- */
    /** Fast O(1) test whether we already listen to the topic. */
    public boolean isSubscribedToTopic(Topic t) {
        return subscriptions.contains(t.topicID);
    }

    /** Join the topic (idempotent).  No network traffic needed at t=0. */
    public void subscribeTopic(Topic t) {
        subscriptions.add(t.topicID);
    }

    /* ------------------------------------------------------ NodeType fields */
    /* ==============  Block-producer state  ============== */
    /** Global (simulation-wide) monotonically increasing content-id generator. */
    private static final AtomicLong CID_GEN = new AtomicLong();
    /** Interval between blocks (ms).  Set in your .ini via `produceInt`; default 10 000 ms. */
    private final long produceInt = Configuration.getLong("produceInt", 10_000);
    /** Timestamp when this node should mint the *next* block. */
    private long nextProduce = Long.MAX_VALUE;   // stays MAX on non-proposers
    // Normal nodes flag
    private boolean isBlockProposerNode = false;
    private boolean isValidatorNode = true;

    // Malicious nodes flags
    private boolean isMaliciousNode = false; // Ommision

    public boolean isBlockProposerNode() {
        return isBlockProposerNode;
    }

    public void setBlockProposerNode(boolean isBlockProposerNode) {
        this.isBlockProposerNode = isBlockProposerNode;
        if (isBlockProposerNode) {
            nextProduce = CommonState.getTime() + produceInt;
        }
    }

    public boolean isValidatorNode() {
        return isValidatorNode;
    }

    public void setValidatorNode(boolean validatorNode) {
        isValidatorNode = validatorNode;
    }

    public boolean isMaliciousNode() {
        return isMaliciousNode;
    }

    public void setMaliciousNode(boolean maliciousNode) {
        isMaliciousNode = maliciousNode;
    }

    /* ----------------------------------------------------------- ctor  */
    public PulpProtocol(String prefix){
        fanout    = Configuration.getInt (prefix+'.'+PAR_FANOUT ,3);
        coverage  = Configuration.getDouble (prefix+'.'+PAR_COVERAGE ,0.04);
        ttl       = Configuration.getInt (prefix+'.'+PAR_TTL    ,3);
        winSz     = Configuration.getInt (prefix+'.'+PAR_WINDOW ,128);
        pullMin   = Configuration.getLong(prefix+'.'+PAR_PULL_MIN ,200);
        pullMax   = Configuration.getLong(prefix+'.'+PAR_PULL_MAX ,30000);
        adjustInt = Configuration.getLong(prefix+'.'+PAR_ADJ_INT  ,1000);
        tid       = Configuration.getPid (prefix+'.'+PAR_TRANSP);
        pulpID    =  this.pulpID = Integer.parseInt(prefix.replaceAll("\\D+",""));

        history        = new HashSet<>(winSz*4);
        tradingWindow  = new RingBuffer(winSz);
        missing        = new ArrayDeque<>();
        localStore     = new HashMap<>();

        long now=CommonState.getTime();
        pullPeriod = pullMax;
        nextPull   = now + pullPeriod;
        lastAdjust = now;
    }
    // In PulpProtocol.java

    public Object clone() {
        PulpProtocol clone = null;
        try {
            clone = (PulpProtocol) super.clone();
        } catch (CloneNotSupportedException e) {
            // This should not happen in PeerSim
            throw new AssertionError(e);
        }

        // CRITICAL FIX: Each cloned protocol needs its own independent state.
        // The default super.clone() only performs a shallow copy, which caused all
        // nodes to share the same collections. Here, we create new, empty
        // collections for each node, giving them their own "brain".
        clone.history = new HashSet<>(winSz * 4);
        clone.tradingWindow = new RingBuffer(winSz);
        clone.missing = new ArrayDeque<>();
        clone.localStore = new HashMap<>();

        // Also reset collections used for analytics
        clone.sampleArrivalTimeById = new HashMap<>();
        clone.seedArrivalTimeById = new HashMap<>();
        clone.iwantSentAt = new HashMap<>();
        clone.seedPartArrivalTimes = new ArrayList<>();
        clone.seedPartRTTTimes = new ArrayList<>();
        clone.sampleArrivalTimes = new ArrayList<>();
        clone.sampleRTTTimes = new ArrayList<>();
        clone.receivedShardIds = new ArrayList<>();

        // Re-initialize pull timing for the new node instance
        long now = CommonState.getTime();
        clone.pullPeriod = this.pullMax;
        clone.nextPull = now + clone.pullPeriod;
        clone.lastAdjust = now;

        return clone;
    }

//    @Override public Object clone(){
//        try{
//            PulpProtocol cp = (PulpProtocol)super.clone();
//            cp.history.addAll(history);
//            cp.tradingWindow.copyFrom(tradingWindow);
//            cp.missing.addAll(missing);
//            cp.localStore.putAll(localStore);
//            cp.pulpID = this.pulpID;
//            return cp;
//        }catch(CloneNotSupportedException e){
//            throw new AssertionError(e); }
//    }

    /* ===================================================== active cycle */
//    @Override public void nextCycle(Node n,int pid){
//        long now = CommonState.getTime();
//
//        if (isBlockProposerNode && now >= nextProduce) {
//            produceBlock(n, pid);
//            nextProduce += produceInt;
//        }
//
//        // Only pull while DAS window is open
//        if (now >= nextPull && now < dasDeadlineAt) {
//            long[] want = pickMissing(8);
//            if (want.length > 0) {
//                sendIWANT(n, pid, want);
//            }
//            nextPull = now + pullPeriod;
//        }
//
//        if(now-lastAdjust>=adjustInt){
//            adjustPullPeriod();
//            lastAdjust=now;
//        }
//    }
    @Override
    public void nextCycle(Node n, int pid) {
        long now = CommonState.getTime();

        if (isBlockProposerNode && now >= nextProduce) {
            produceBlock(n, pid);
            nextProduce += produceInt;
        }

        // Periodically try to pull something we are missing from a RANDOM peer.
        if (now >= nextPull) {
            if (!missing.isEmpty()) {
//                long[] want = pickMissing(8); // amount of parts missing asking from a nodes per patch
                sendIWANT(n, pid);
            }
            nextPull = now + pullPeriod;
        }

        if (now - lastAdjust >= adjustInt) {
            adjustPullPeriod();
            lastAdjust = now;
        }
    }
//    public void nextCycle(Node n, int pid) {
//        long now = CommonState.getTime();
//
//        if (isBlockProposerNode && now >= nextProduce) {
//            produceBlock(n, pid);
//            nextProduce += produceInt;
//        }
//
//        // FIX: The periodic puller should run continuously, not just inside a window.
//        // This makes the behavior faithful to the paper's description.
//        if (now >= nextPull) {
//            long[] want = pickMissing(8);
//            if (want.length > 0) {
//                sendIWANT(n, pid, want);
//            }
//            nextPull = now + pullPeriod;
//        }
//
//        if (now - lastAdjust >= adjustInt) {
//            adjustPullPeriod();
//            lastAdjust = now;
//        }
//    }

    /* ------------------------------------------------ produce one new block */
    private void produceBlock(Node self, int pid) {

        long now        = CommonState.getTime();
        long patchStart = now - (now % (3 * SLOT_MS));   // 12 s patch origin
        long seedAt     = patchStart;                    // slot 0  (t … t+4 s)
        long sampleAt   = seedAt + SLOT_MS;             // slot 1  (t+4 … t+8 s)
        shardingBasedDistribution();   // your existing hop-0

        EDSimulator.add(seedAt   - now,
                new SimpleEvent(EVT_SEED),   self, pid);
        EDSimulator.add(sampleAt - now,
                new SimpleEvent(EVT_SAMPLE), self, pid);

        nextProduce = patchStart + 3 * SLOT_MS;         // next patch
    }

    // When > now, we’re inside the SEED (push) window; otherwise we’re in SAMPLE (pull)
    private long seedWindowUntil = Long.MIN_VALUE;

    /** Called by HeartbeatManager at the start of the short push window. */
    private long _lastSeedSlot = -1;
    private void enterSeedWindow(Node self, int pid, long slot) {
        long now = CommonState.getTime();
        long seedLen = Configuration.getLong("control.heartbeat.seedWindowLen", 150);
        seedWindowUntil = now + seedLen;

        // --- start-of-slot bookkeeping ---
        lastSeedStart = now;
        dasDeadlineAt = now + DAS_WINDOW_MS;
        pullStartedThisSlot = false;
        synchronized (IHAVE_LOCK) { SLOT_CIDS.clear(); }
    }


    /** Called by HeartbeatManager when we switch to the pull-only window. */
    private void enterSampleWindow(Node self, int pid, long slot) {
        // Close the push window
        seedWindowUntil = Long.MIN_VALUE;

        if (CommonState.getTime() >= nextPull)
            nextPull = CommonState.getTime();

        // (Optional) kick a pull round immediately so nodes don’t wait for their timer
//        tryKickPull(self, pid);
    }

//    /** Tiny helper: send a small IWANT batch for IDs currently missing. */
//    private void tryKickPull(Node self, int pid) {
//        if (missing == null || missing.isEmpty()) return;
//
//        // Pull up to this many IDs right now (tweak as you like)
//        final int MAX_PULL = 8;
//
//        int n = Math.min(MAX_PULL, missing.size());
//        long[] want = new long[n];
//
//        int i = 0;
//        for (Long id : missing) {
//            if (i >= n) break;
//            want[i++] = id;
//        }
//
//        // If your protocol has a different helper, replace sendIWANT(...) with it
//        try {
//            sendIWANT(self, pid, want);
//        } catch (Throwable ignore) {
//            System.out.println("[IGNORE: ] tryKickPull function");
//        }
//    }



    /* =================================================== event handler */
//    @Override
//    public void processEvent(Node n, int pid, Object ev) {
//
//        /* initialise cached protocol id once */
//        if (pulpID < 0) pulpID = pid;
//
//
//        /* ─────────────────────────────────────────────
//         *  0.  Phase events (seed/sample)
//         * ──────────────────────────────────────────── */
//        if (ev instanceof SimpleEvent) {
//            SimpleEvent se = (SimpleEvent) ev;
//            if (se.getType() == EVT_SEED) {
//                enterSeedWindow(n, pid, se.getSlot());
//                return;
//            }
//            if (se.getType() == EVT_SAMPLE) {
//                enterSampleWindow(n, pid, se.getSlot());
//                return;
//            }
//        }
//        /* ─────────────────────────────────────────────
//         *  1.  Gossip-layer protocol messages
//         * ──────────────────────────────────────────── */
//        if (ev instanceof Message m) {
//            switch (m.getType()) {
//                case Message.MSG_IHAVE:
//                    onIHAVE(n, pid, m);
//                    break;
//
//                case Message.MSG_IWANT:
//                    onIWANT(n, pid, m);
//                    break;
//
//                case Message.MSG_DATA:
//                    onDATA(n, pid, m);
//                    break;
//
//                /* block proposer has created a new block/shards  */
//                case Message.MSG_BLOCK_PROPOSER:
//                    produceBlock(n, pid);
//            }
//            return;
//        }
//
//    }

    /* =================================================== event handler */
    @Override
    public void processEvent(Node n, int pid, Object ev) {

        /* initialise cached protocol id once */
        if (pulpID < 0) pulpID = pid;

        /* ─────────────────────────────────────────────
         *  0. Phase events (seed / sample)
         * ──────────────────────────────────────────── */
        if (ev instanceof SimpleEvent se) {
            switch (se.getType()) {
                case EVT_SEED:
                    // enter push (seed) window
                    enterSeedWindow(n, pid, se.getSlot());
                    return;

                case EVT_SAMPLE:
                    // leave push; enter pull (sample) window
                    enterSampleWindow(n, pid, se.getSlot());
                    return;
            }
        }

        /* ─────────────────────────────────────────────
         *  1. Gossip-layer protocol messages
         * ──────────────────────────────────────────── */
        if (!(ev instanceof Message m)) return;
        this.bytesRx += m.size();

        switch (m.getType()) {

            /* block proposer creates a new block/shards (only meaningful in seed) */
            case Message.MSG_BLOCK_PROPOSER:
                    produceBlock(n, pid);       // this will call your seeding logic

                return;

            /* IHAVE: during seed → forward with TTL; after seed → just record/TW */
            case Message.MSG_IHAVE:
                    onIHAVE(n, pid, m);
                return;

            /* IWANT/DATA: safe to serve in any phase; replying early doesn’t hurt push */
            case Message.MSG_IWANT:
                onIWANT(n, pid, m);   // first-available reply + TW in extra (per our earlier change)
                return;

            case Message.MSG_DATA:
                onDATA(n, pid, m);    // store, remove from missing, merge TW, RTT bookkeeping
                return;

            default:
                return;
        }
    }



    private int estimateNetworkSize() {
        // cheap fallback: use current overlay size – good enough for simulation
        return Configuration.getInt("NUMBER_OF_VALIDATORS", 16384);
    }


    //    private int computeTTL(int nEst) {
//        //   c_est = 1 - (1 - FANOUT / nEst)^TTL     ⇒
//        //   TTL   = ceil( log(1-c_est) / log(1-F/n) )
//        double fOverN = (double) fanout / nEst;
//        double ttl = Math.log(1.0 - coverage) /
//                Math.log(1.0 - fOverN);
//        return (int) Math.max(1, Math.ceil(ttl));
//    }


    /* -------------------------------------------------------------------------
     *  Phase-2: adaptive “sampling” exactly as described in §3.4 of the PULP
     *  paper – each node issues a handful of IWANT pulls to random peers,
     *  letting the existing PULP logic (sendIWANT/onIWANT/onDATA) do the
     *  heavy lifting.  A tiny cap keeps bandwidth per slot bounded.
     * ---------------------------------------------------------------------- */
//    private void samplingPhase(Node self, int pid) {
//
//        // 3 by default – light on the wire
//
//        for (int i = 0; i < fanout && !missing.isEmpty(); i++) {
//            long[] want = pickMissing(8);
//            if (want.length > 0) {
//                sendIWANT(n, pid, want);
//            }             // already rotates ‘missing’ list
//            System.out.printf(
//                    "[SAMPLE] sampling phase executed at t=%d%n",
//                    CommonState.getTime());
//        }
//    }

    /* -------------------------------------------------------------------------
     *  Paper-correct seeding: push cid exactly TTL×FANOUT times (≤ 0.05 N).
     * ---------------------------------------------------------------------- */
    private void seedMessage(Node self, int pid, long cid, byte[] payload) {

        /* 0. store locally & advertise in trading window */
        addToLocal(cid, payload);

        // NEW: proposer counts as "seen"
        int selfIdx = ((GeneralNode) self).getIndex();
        markSeenIHAVE(cid, selfIdx);

        // NEW: remember this shard id for slot-level coverage check (proposer only)
        if (isBlockProposerNode) {
            synchronized (IHAVE_LOCK) { SLOT_CIDS.add(cid); }
        }

        // =================== FIX IS HERE ===================
        // Use the small, fixed TTL from the config file (e.g., 4),
        // not the very large calculated value from chooseSeedTTL().
        int ttl = this.ttl;
        // =================================================

        /* 2. fire the first IHAVE wave */
        fanoutIHAVE(self, pid, cid, ttl);
    }

    private int chooseSeedTTL(Node self){
        if (FIXED_TTL > 0) return Math.min(FIXED_TTL, ttl);
        int n = Math.max(1, estimateNetworkSize());
        double fOverN = (double) fanout / n;
        double ttl = Math.log(1.0 - coverage) / Math.log(1.0 - Math.max(1e-9, fOverN));
        return (int) Math.min(ttl, (int) Math.max(1, Math.ceil(ttl)));
    }


    /* ----------------------------------------------------- PUSH (IHAVE) */
    /**
     * Handles an incoming IHAVE message during the seeding (push) phase.
     * This logic implements the classic "rumor mongering" protocol.
     *
     * @param self  The node processing the message.
     * @param pid   The protocol identifier.
     * @param ihave The received IHAVE message.
     */
    private void onIHAVE(Node self, int pid, Message ihave) {
        if (isDEBUG){
//            System.out.printf("[onIHAVE] Node %d received advertisement for cid=%d from Node %s.%n",
//                    self.getID(), ihave.id, shortId(ihave.src));
            System.out.printf("[onIHAVE] Node %s received advertisement for cid=%d from Node %s.%n",
                    shortId(ihave.dest), ihave.id, shortId(ihave.src));
        }
        long cid = ihave.id;

        // --- Analytics ---
        long now = CommonState.getTime();
        if (this.seedArrivalTimeById.putIfAbsent(cid, now) == null) {
            this.seedPartArrivalTimes.add(now);
        }

        // If we have already seen this message, do nothing further.
        if (history.contains(cid)) {
            mergeTW(ihave);
            return;
        }

        // --- This is a NEW advertisement ---

        // 1. Add the new cid to our state and mark it as missing.
        addSeen(cid);
        addToLocal(cid, null); // Adds to history and trading window
        if (!missing.contains(cid)) {
            missing.addLast(cid);
        }
        mergeTW(ihave); // Learn about other messages from the advertiser's trading window

        // 2. Continue the push phase: forward the advertisement to our own neighbors.
        int ttlLeft = (int) Math.max(0, ihave.typeID - 1);
        if (ttlLeft > 0) {
            fanoutIHAVE(self, pid, cid, ttlLeft);
        }
    }

//    private void onIHAVE(Node self, int pid, Message ihave) {
//        if (isDEBUG){
//            System.out.printf("[onIHAVE] Node %d received advertisement for cid=%d from Node %s.%n",
//                    self.getID(), ihave.id, shortId(ihave.src));
//        }
//        long cid = ihave.id;
//        long now = CommonState.getTime();
//        if (this.seedArrivalTimeById.putIfAbsent(cid, now) == null) {
//            this.seedPartArrivalTimes.add(now);
//        }
//
//        // Requirement 3: When a node receives a message that it has already received, it simply ignores it.
//        if (history.contains(cid)) {
//            // Even if we ignore it for forwarding, we can still learn about other messages from its trading window.
//            mergeTW(ihave);
//            return;
//        }
//
//        // --- This is the first time we've seen this message ---
//
//        // Mark the message as seen by adding it to our history.
//        // The addToLocal helper function handles this.
//        addToLocal(cid, (ihave.body instanceof byte[]) ? (byte[]) ihave.body : null);
//        missing.remove(cid); // Ensure it's not in our "missing" list.
//        mergeTW(ihave); // Process the trading window for new message IDs.
//
//        // Global coverage tracking for simulation analysis.
//        markSeenIHAVE(cid, ((GeneralNode) self).getIndex());
//
//        if (isBlockProposerNode && !pullStartedThisSlot && coverageReachedForAllSeeded()) {
//            broadcastStartPullIfNeeded();
//        }
//
//        // Requirement 1: Decrease its TTL by one.
//        // The TTL is carried in the message's typeID field.
//        int ttlLeft = (int) Math.max(0, ihave.typeID - 1);
//
//        if(isDEBUG){
//            System.out.printf("[PUSH] Node %d received IHAVE for cid=%d. TTL was %d, is now %d.%n",
//                    self.getID(), cid, (int)ihave.typeID, ttlLeft);
//        }
//
//
//        // Requirement 2: If TTL is not lower than zero, forward the message to FANOUT random other nodes.
//        if (ttlLeft > 0) {
//            if(isDEBUG){
//                System.out.printf("[PUSH] Node %d forwarding cid=%d with TTL=%d to %d peers.%n",
//                        self.getID(), cid, ttlLeft, fanout);
//            }
//            fanoutIHAVE(self, pid, cid, ttlLeft);
//        }
//    }

    private BitSet seenSetFor(long cid) {
        synchronized (IHAVE_LOCK) {
            return IHAVE_SEEN.computeIfAbsent(cid, k -> new BitSet(estimateNetworkSize()));
        }
    }

    private void markSeenIHAVE(long cid, int nodeIndex) {
        synchronized (IHAVE_LOCK) {
            seenSetFor(cid).set(nodeIndex);
        }
    }

    private boolean coverageReached(long cid) {
        BitSet bs;
        synchronized (IHAVE_LOCK) { bs = (BitSet) seenSetFor(cid).clone(); }
        int n = Math.max(1, estimateNetworkSize());
        int target = (int) Math.ceil(coverage * n);
        return bs.cardinality() >= target;
    }

    /** Do we have 4% coverage for *all* cids seeded this slot? (proposer checks) */
    private boolean coverageReachedForAllSeeded() {
        synchronized (IHAVE_LOCK) {
            if (SLOT_CIDS.isEmpty()) return false;
            int n = Math.max(1, estimateNetworkSize());
            int target = (int) Math.ceil(coverage * n);
            for (long cid : SLOT_CIDS) {
                BitSet bs = IHAVE_SEEN.get(cid);
                if (bs == null || bs.cardinality() < target) return false;
            }
        }
        return true;
    }

    /** Early switch to pull for the whole network. Call once. */
    private void broadcastStartPullIfNeeded() {
        if (pullStartedThisSlot) return;
        pullStartedThisSlot = true;
        for (int i = 0; i < estimateNetworkSize(); i++) {
            Node v = Network.get(i);
            EDSimulator.add(0, new SimpleEvent(EVT_SAMPLE), v, pulpID);
        }
    }

    private String shortId(BigInteger id) {
        if (id == null) return "null";
        String hex = id.toString(16);
        // Take the first 4 characters, or fewer if the string is shorter than 4.
        return hex.substring(0, Math.min(hex.length(), 4));
    }


    /* --------------------------------------------------- PULL request */
    private void onIWANT(Node self, int pid, Message iwant) {
        if(isDEBUG){
//            System.out.printf("[onIWANT] Node %d received pull request for %d items from Node %s.%n",
//                    self.getID(), ((long[]) iwant.body).length, shortId(iwant.src));
            System.out.printf("[onIWANT] Node %s received pull request for %d items from Node %s.%n",
                    shortId(iwant.dest), ((long[]) iwant.body).length, shortId(iwant.src));
        }
        long[] req = (long[]) iwant.body;

        // First-available reply, in the order requested
        long chosen = -1L;
        byte[] dat  = null;
        for (long id : req) {
            dat = localStore.get(id);
            if (dat != null) { chosen = id; break; }
        }

        if (chosen < 0) { uselessPulls++; return; }

        // craft DATA + TW
        Message data = new Message(Message.MSG_DATA, dat, 0);
        data.id   = chosen;   // report the id we’re replying with
//        data.src  = BigInteger.valueOf(self.getID());
        data.src  = this.getNodeId();
        data.dest = iwant.src;
        data.setExtra(new TWExtra(tradingWindow.snapshot(), CommonState.getTime()));

        Node dst = peersim.PULP.CustomDistribution.networkNodes.get(iwant.src);
        if (dst != null) {
            send(self, dst, pid, data);
//            System.out.println("SENT DATA from " + shortId(data.src) + " to " + shortId(data.dest));
        }

        usefulPulls++;

    }

    private static final boolean LOG_DATA_RECEIVE = true;
    private boolean gotViaPush  = false;   // saw a DATA we didn't ask for
    private boolean gotViaPull  = false;   // saw a DATA replying to IWANT

    public boolean gotPush() { return gotViaPush; }
    public boolean gotPull() { return gotViaPull; }
    /* ---------------------------------------------------- PULL reply */
    private void onDATA(Node self, int pid, Message data) {
        if (isDEBUG){
//            System.out.printf("[onDATA] Node %d received DATA for cid=%d from Node %s.%n",
//                    self.getID(), data.id, shortId(data.src));
            System.out.printf("[onDATA] Node %s received DATA for cid=%d from Node %s.%n",
                    shortId(data.dest), data.id, shortId(data.src));
        }

        if (data.body == null) {         // peer had none of the IDs
            uselessPulls++;                   // long counter
            return;
        }

        boolean fromPull = iwantSentAt.containsKey(data.id);
        if (fromPull) gotViaPull = true;
        else          gotViaPush = true;

        if (LOG_DATA_RECEIVE) {
            int idx = ((GeneralNode) self).getIndex();
            int sz  = (data.body instanceof byte[]) ? ((byte[]) data.body).length : -1;

            // If we had a pending IWANT → this is a pull reply
//            boolean fromPull = iwantSentAt.containsKey(data.id);
            String  via      = fromPull ? "PULL" : "PUSH";

            long now = CommonState.getTime();
            System.out.printf("[DATA-RECV] from=%s node=%s cid=%d  size=%dB  via=%s  t=%d%n",
                    shortId(data.src), shortId(this.nodeId), data.id, sz, via, now);
        }

        usefulPulls++;

        long cid = data.id;

        if (history.contains(cid)) {
            return;
        }

        // --- This is the first time we are receiving this data ---
        if (isDEBUG){
            System.out.printf("[GOSSIP] Node %d received new DATA for cid=%d. Processing and starting a push.%n",
                    self.getID(), cid);
        }

        // 1. Store the payload and update local state.
        byte[] payload = (data.body instanceof byte[]) ? (byte[]) data.body : null;
        addToLocal(cid, payload);
        missing.remove(cid);

        // 2. Merge the sender's trading window.
        mergeTW(data);

        if (CommonState.getTime() < seedWindowUntil && !coverageReached(cid)) {
            fanoutIHAVE(self, pid, cid, this.ttl);
        }

        // --- Analytics ---
        long now = CommonState.getTime();
        if (this.sampleArrivalTimeById.putIfAbsent(cid, now) == null) {
            this.sampleArrivalTimes.add(now);
            this.receivedShardIds.add(cid);
        }
        Long t0 = iwantSentAt.remove(cid);
        if (t0 != null && now >= t0) {
            this.sampleRTTTimes.add(now - t0);
        }
    }

    /* ---------------------------------------------------- PULL reply */
//    private void onDATA(Node self, int pid, Message data) {
//        if (isDEBUG){
//            System.out.printf("[onDATA] Node %d received DATA for cid=%d from Node %s.%n",
//                    self.getID(), data.id, shortId(data.src));
//        }
//        long cid = data.id;
//
//        // Requirement: Only gossip data you are seeing for the FIRST time.
//        // If the data is already in our history, we have already processed and gossiped it.
//        if (history.contains(cid)) {
//            return;
//        }
//
//        long now = CommonState.getTime();
//        // Record the arrival time of this SAMPLE data.
//        if (this.sampleArrivalTimeById.putIfAbsent(cid, now) == null) {
//            this.sampleArrivalTimes.add(now);
//            this.receivedShardIds.add(cid); // Use cid instead of now
//        }
//
//        // Calculate the Round-Trip Time for this pull request.
//        Long t0 = iwantSentAt.remove(cid);
//        if (t0 != null && now >= t0) {
//            this.sampleRTTTimes.add(now - t0);
//        }
//
//        // --- This is the first time we are receiving this data ---
//        if (isDEBUG){
//            System.out.printf("[GOSSIP] Node %d received new DATA for cid=%d. Processing and starting a push.%n",
//                    self.getID(), cid);
//        }
//
//        // 1. Store the payload and update local state.
//        //    addToLocal also adds the ID to our history, preventing re-processing.
//        byte[] payload = (data.body instanceof byte[]) ? (byte[]) data.body : null;
//        addToLocal(cid, payload);
//        missing.remove(cid);
//
//        // 2. Merge the sender's trading window to learn about other potential messages.
//        mergeTW(data);
//
//
//        fanoutIHAVE(self, pid, cid, this.ttl);
//
//        // --- The rest of the method is for logging and analytics ---
//        receivedShardIds.add(cid);
//
//        // This was a pull reply for a message we were actively missing.
//        sampleArrivalTimes.add(now);
//        sampleArrivalTimeById.putIfAbsent(cid, now);
//
//    }


    /* ===================================================== SENDERS  */

//    private long[] pickMissing(int max) {
//        if (missing == null || missing.isEmpty()) return new long[0];
//
//        int n = Math.min(max, missing.size());
//        long[] out = new long[n];
//
//        for (int i = 0; i < n; i++) {
//            long id = missing.pollFirst();   // pop head
//            out[i]  = id;
//            missing.addLast(id);             // push tail  ➜ round-robin
//        }
//        return out;
//    }

    /** periodic pull */
//    private void sendIWANT(Node self, int pid, long[] wantIds) {
//        if (missing.isEmpty()) {
//            uselessPulls++;                               // long counter
//            return;
//        }
//
//        long[] want = pickMissing(8);
//        Node peer = randomPeer(self);
//        if (peer == null) return;
//
//        long now = CommonState.getTime();
//        for (long id : wantIds) {
//            this.iwantSentAt.putIfAbsent(id, now);
//        }
//
//        Message iwant = new Message(Message.MSG_IWANT, want, 0);
//        iwant.src  = getNodeId();
//        iwant.dest = ((PulpProtocol) peer.getProtocol(pid)).getNodeId();
//        send(self, peer, pid, iwant);
//    }
    private void sendIWANT(Node self, int pid) {

        /* 0 ─ choose a peer (abort only if view is empty) */
        Node peer = randomPeer(self);
        if (peer == null) return;

        /* 1 ─ build the WANT list (round-robin if we have any IDs) */
        final int BATCH = 8;
        long[] want;

        if (missing.isEmpty()) {
            /* fully synced ➜ send an *empty* IWANT so it counts as useless */
            want = new long[0];
            uselessPulls++;                      // **now recorded**
        } else {
            int ask = Math.min(BATCH, missing.size());
            want = new long[ask];

            for (int i = 0; i < ask; i++) {
                long id = missing.pollFirst();   // pop head
                want[i]  = id;
                missing.addLast(id);             // push tail  (round-robin)
            }
            usefulPulls++;                       // optimistic; will adjust in onDATA
        }

        /* 2 ─ remember when we asked (for RTT stats) */
        long now = CommonState.getTime();
        for (long id : want) iwantSentAt.putIfAbsent(id, now);

        /* 3 ─ send the IWANT */
        Message m = new Message(Message.MSG_IWANT, want, /*ttl*/0);
        m.src  = getNodeId();
        m.dest = ((PulpProtocol) peer.getProtocol(pid)).getNodeId();

        send(self, peer, pid, m);

        /* 4 ─ optional debug log */
        if (isDEBUG) {
            String list = java.util.Arrays.stream(want)
                    .mapToObj((long id) -> shortId(BigInteger.valueOf(id)))
                    .collect(java.util.stream.Collectors.joining(","));
            System.out.printf("[IWANT] node=%s → %s want=%s t=%d%n",
                    shortId(this.nodeId), shortId(m.dest), list, now);
        }
    }



    /** fan-out push: ONE wave, no recursion */
    private void fanoutIHAVE(Node self, int pid, long cid, int ttlLeft) {
        if (ttlLeft <= 0) return;
        if (ttlLeft > 1 && coverageReached(cid)) return;

        long[] twSnap = tradingWindow.snapshot();
        TWExtra twx = new TWExtra(twSnap, CommonState.getTime());

        // Get the source node's correct BigInteger ID from its protocol instance.
        PulpProtocol selfProto = (PulpProtocol) self.getProtocol(pid);
        BigInteger selfNodeId = selfProto.getNodeId();

        for (Node peer : samplePeers(self, fanout)) {
            // Get the destination peer's correct BigInteger ID.
            PulpProtocol peerProto = (PulpProtocol) peer.getProtocol(pid);
            BigInteger peerNodeId = peerProto.getNodeId();

            if (peerNodeId == null) continue; // Skip if peer has no ID yet

            Message ih = new Message(Message.MSG_IHAVE, null, ttlLeft);
            ih.id   = cid;
            ih.src  = selfNodeId;
            ih.dest = peerNodeId;
            ih.setExtra(twx);

            send(self, peer, pid, ih);
            // Safer: Build the string first, then print
            if (isDEBUG){
                String logMessage = String.format("[SEED] cid=%d fanout=%d TTL=%d from=%s to=%s", cid, fanout, ttlLeft, shortId(this.nodeId), shortId(ih.dest));
                System.out.println(logMessage);
            }

        }
    }

//    private void fanoutIHAVE(Node self, int pid, long cid, int ttlLeft) {
//
//        if (ttlLeft <= 0) return;                 // stop when TTL is 0
//
//        long[] tw = tradingWindow.snapshot();     // payload to piggy-back
//
//        /* optional, single debug line */
//        if (isDEBUG)
//        System.out.printf("[SEED] cid=%d fanout=%d TTL=%d%n",
//                cid, fanout, ttlLeft);
//
//        for (Node peer : samplePeers(self, fanout)) {
//            Message ih = new Message(Message.MSG_IHAVE, tw, ttlLeft);
//            Message ih = new Message(Message.MSG_IHAVE, null, ttlLeft);
//            ih.id   = cid;
//            ih.src  = BigInteger.valueOf(self.getID());
//            ih.dest = BigInteger.valueOf(peer.getID());
//           ih.setExtra(tw);
//            ih.setExtra(new TWExtra(tradingWindow.snapshot(), CommonState.getTime()));
//            send(self, peer, pid, ih);
//            System.out.println("[SEND SEED] cid=%d src=%f --> dest=%f", cid, ih.src,  ih.dest);
//        }
//    }


    /* ===================================================== ADAPTATION */
    private void adjustPullPeriod(){
        int  miss   = missing.size();
        int  delta  = miss - (int)lastMissingCount;
        lastMissingCount = miss;

        if(delta>0){                               // backlog grows → speed-up
            pullPeriod = Math.max(pullMin , adjustInt / delta);
        }else{
            double useless = uselessPulls / (double)(usefulPulls+uselessPulls+1e-6);
            pullPeriod = (useless>0.5)
                    ? Math.min(pullMax,(long)(pullPeriod*1.10))
                    : Math.max(pullMin,(long)(pullPeriod*0.90));
        }
        usefulPulls=uselessPulls=0;
    }

    /* ======================================================= HELPERS */

    private void addToLocal(long id, byte[] payload){
        history.add(id);
        tradingWindow.add(id);
        if(payload != null) {
            missing.remove(id);
            localStore.put(id, payload);
        }
    }

    private void addSeen(long id){
        history.add(id);
        tradingWindow.add(id);
    }

    private void mergeTW(Message m){
        long[] tw = null;
        Object ex = m.getExtra();
        if (ex instanceof TWExtra) {
            tw = ((TWExtra) ex).tw;
        } else if (ex instanceof long[]) {
            tw = (long[]) ex;           // legacy support
        } else if (m.body instanceof long[]) {
            tw = (long[]) m.body;       // legacy support
        }

        if (tw != null) {
            for (long id : tw) {
                if (!history.contains(id) && !missing.contains(id)) {
                    missing.addLast(id);    // learned via TW → schedule pull
                }
            }
        }

        // IHAVE without payload ⇒ mark its own id as missing so pull can fetch it
        if (m.getType() == Message.MSG_IHAVE && !(m.body instanceof byte[])) {
            if (!history.contains(m.id) && !missing.contains(m.id)) {
                missing.addLast(m.id);
            }
        }
    }


//    private void mergeTW(Message m){
//        long[] tw = null;
//        Object ex = m.getExtra();
//        if (ex instanceof TWExtra) {
//            tw = ((TWExtra) ex).tw;
//        } else if (ex instanceof long[]) {
//            tw = (long[]) ex;
//        } else if (m.body instanceof long[]) {
//            // backward compatibility: older messages used body for TW
//            tw = (long[]) m.body;
//        }
//        if (tw != null) {
//            for (long id : tw) {
//                if (!history.contains(id) && !missing.contains(id)) {
//                    missing.addLast(id);    // learned via TW → schedule pull
//                }
//            }
//        }
//        // If this IHAVE did not include the payload for its own ID, mark it missing
//        if (m.getType() == Message.MSG_IHAVE && !(m.body instanceof byte[])) {
//            if (!history.contains(m.id) && !missing.contains(m.id)) {
//                missing.addLast(m.id);
//            }
//        }else if (m.body instanceof long[]) {
//            // backward compatibility: older messages used body for TW
//            tw = (long[]) m.body;
//        }
//        if (tw != null) {
//            for (long id : tw) {
//                if (!history.contains(id) && !missing.contains(id)) {
//                    missing.addLast(id);    // learned via TW → schedule pull
//                }
//            }
//        }
//        // If this IHAVE did not include the payload for its own ID, mark it missing
//        if (m.getType() == Message.MSG_IHAVE && !(m.body instanceof byte[])) {
//            if (!history.contains(m.id) && !missing.contains(m.id)) {
//                missing.addLast(m.id);
//            }
//        }
//    }

    /* tiny transport shim */
    private void send(Node src,Node dst,int pid,Message msg){
        this.bytesTx += msg.size();

        Transport t=(Transport)src.getProtocol(tid);
        t.send(src,dst,msg,pid);
    }

    private Node randomPeer(Node self){
        if(estimateNetworkSize()<2) return null;
        Node n;
        do n=Network.get(CommonState.r.nextInt(estimateNetworkSize()));
        while(n==self);
        return n;
    }
    private List<Node> samplePeers(Node self,int k){
        List<Node> out=new ArrayList<>(k);
        while(out.size()<k){
            Node n=randomPeer(self);
            if(!out.contains(n)) out.add(n);
        }
        return out;
    }

    /* ---------------------------------------------------- utils */
    private static byte[] toByteArray(List<DataChunk> chunks) {
        int len = chunks.stream().mapToInt(c -> c.data.length).sum();
        ByteBuffer buf = ByteBuffer.allocate(len);
        for (var c : chunks) buf.put(c.data);
        return buf.array();
    }


    /* tiny holder for one content piece */
    private static final class DataChunk{ final long id; final byte[] data;
        DataChunk(long id,byte[] d){ this.id=id;this.data=d;} }

    /* simple circular buffer of longs */
    private static final class RingBuffer{
        private final long[] buf; private int head=0,size=0;
        RingBuffer(int cap){ buf=new long[cap]; }
        void add(long x){ if(contains(x))return;
            buf[(head+size)%buf.length]=x;
            if(size<buf.length) size++; else head=(head+1)%buf.length; }
        boolean contains(long x){ for(int i=0;i<size;i++)
            if(buf[(head+i)%buf.length]==x) return true; return false; }
        long[] snapshot(){ long[] a=new long[size];
            for(int i=0;i<size;i++) a[i]=buf[(head+i)%buf.length]; return a; }
        void copyFrom(RingBuffer o){ System.arraycopy(o.buf,0,buf,0,buf.length);
            head=o.head; size=o.size; }
    }
    /* -------------------------------------------------------------------------
     *  Paper-faithful send: one hop, constant latency, no local queue.
     * --------------------------------------------------------------------- */
    public void publishMessage(Message msg,
                               BigInteger                   dstId,
                               int                          pid) {

        /* 1 ─ optional omission ( NOT part of the paper; delete if unused ) */
        if (isMaliciousNode()) return;

        /* 2 ─ If we originate the DATA/IHAVE, keep a copy for future IWANTs */
        if (msg.src != null && msg.src.equals(this.nodeId) && msg.body != null) {
            messageCache.putIfAbsent(msg.id,
                    (Message) msg.copyFor(dstId));
        }

        /* 3 ─ Resolve PeerSim nodes and use the standard 'send' helper */
        Node src  = CustomDistribution.networkNodes.get(this.nodeId);
        Node dst  = CustomDistribution.networkNodes.get(dstId);

        // Defensive check to ensure nodes exist before sending.
        if (src == null || dst == null) {
            System.err.printf("Error: Could not find node for src=%s or dst=%s%n", this.nodeId, dstId);
            return;
        }

        // FIXED: Use the existing, correct 'send' helper method.
        // This was the source of the bug.
        send(src, dst, pid, msg);
    }

    public Message createMessage(long id, int type, BigInteger src, BigInteger dest,
                                 String topicID, Object body,
                                 boolean isRow, int RowOrColNum,
                                 int partNum, long timeStamp, long ackid) {
        Message msg;
        if (id == -1) {
            msg = new Message(type, isRow, RowOrColNum, partNum, ackid);
            msg.timestamp = CommonState.getTime();
        } else {
            msg = new Message(id, type, isRow, RowOrColNum, partNum, ackid);
            msg.timestamp = timeStamp;
        }
        msg.src = src;
        msg.dest = dest;
        msg.messageTopicID = topicID;
        msg.body = body;
        return msg;
    }



    private static int shardUID(boolean isRow, int index, int part) {
        return (isRow ? 1 << 31 : 0)           // MSB = axis
                | ((index & 0x1FF) << 22)         // 9 bits row/col#
                | ((part  & 0x1F) << 17);         // 5 bits part#
    }

    private static final List<List<BigInteger>> ROW_HOLDERS = new ArrayList<>();
    private static final List<List<BigInteger>> COL_HOLDERS = new ArrayList<>();

    static {
        int rows = Configuration.getInt("NUMBER_OF_ROWS");
        int cols = Configuration.getInt("NUMBER_OF_COLUMNS");
        for (int r = 0; r < rows; r++) ROW_HOLDERS.add(new ArrayList<>());
        for (int c = 0; c < cols; c++) COL_HOLDERS.add(new ArrayList<>());
    }

    private static void rememberCustodian(boolean isRow, int index,
                                          BigInteger nodeId) {
        ensureCapacity();
        List<BigInteger> list = (isRow ? ROW_HOLDERS : COL_HOLDERS).get(index);
    }

    private static void ensureCapacity() {
        if (!ROW_HOLDERS.isEmpty()) return;           // already sized
        int rows = Configuration.getInt("NUMBER_OF_ROWS");
        int cols = Configuration.getInt("NUMBER_OF_COLUMNS");
        while (ROW_HOLDERS.size() < rows) ROW_HOLDERS.add(new ArrayList<>());
        while (COL_HOLDERS.size() < cols) COL_HOLDERS.add(new ArrayList<>());
    }


    /* -------------------------------------------------------------------------
     *  Seed a fresh block using row/column shards exactly like your GossipSub
     *  prototype did.
     * ---------------------------------------------------------------------- */
//    private void shardingBasedDistribution() {
//        Node self = peersim.PULP.CustomDistribution.networkNodes.get(this.nodeId);
//        int pid = this.pulpID < 0 ? -1 : this.pulpID;
//
//
//        final int divisions = NUMBER_OF_ROW_OR_COLUMN_HOLDERS_PER_TOPIC;
//        final int kCopies   = Math.max(1, Configuration.getInt("K_COPIES", 1));
//        final int rcCfg     = Configuration.getInt("NUMBER_OF_ROWS_AND_COLS_IN_A_TOPIC", 2);
//
//        boolean nextTopicIsRow = true;
//        int globalRow = 0, globalCol = 0;
//        Block blk = block;
//
//        for (Topic topic : CustomDistribution.topics.values()) {
//
//            int rowsPerTopic, colsPerTopic;
//            if (rcCfg == 1) {
//                rowsPerTopic = nextTopicIsRow ? 1 : 0;
//                colsPerTopic = nextTopicIsRow ? 0 : 1;
//                nextTopicIsRow = !nextTopicIsRow;
//            } else {
//                rowsPerTopic = rcCfg / 2;
//                colsPerTopic = rowsPerTopic;
//            }
//
//            System.out.printf(
//                    "[SHARD-DIST] divisions=%d  k=%d  rows/cols per %s = %d/%d%n",
//                    divisions, kCopies, topic.topicID, rowsPerTopic, colsPerTopic);
//
//            List<Node> members = topic.getMembers().isEmpty()
//                    ? List.of(CustomDistribution.blockProposerNode)
//                    : new ArrayList<>(topic.getMembers());
//
//            if (members.size() < divisions * kCopies) {
//                System.err.printf("[WARN] %s: only %d members – expected ≥ %d%n",
//                        topic.topicID, members.size(), divisions * kCopies);
//                return;
//            }
//
//            int rowsSent = 0, colsSent = 0;
//            boolean sendRowNext = true;
//
//            while (rowsSent < rowsPerTopic || colsSent < colsPerTopic) {
//
//                boolean sendingRow = sendRowNext
//                        ? rowsSent < rowsPerTopic
//                        : colsSent >= colsPerTopic;
//
//                int shardIndex = sendingRow ? globalRow : globalCol;
//                int dimLen = sendingRow
//                        ? Configuration.getInt("NUMBER_OF_ROWS")
//                        : Configuration.getInt("NUMBER_OF_COLUMNS");
//
//                if (shardIndex >= dimLen) break;
//
//                int partSize = dimLen / divisions;
//
//                Collections.shuffle(members, CommonState.r);
//
//                for (int part = 0; part < divisions; part++) {
//                    for (int copy = 0; copy < kCopies; copy++) {
//
//                        Node peer = members.get(part * kCopies + copy);
//
//                        // =================== FIX IS HERE ===================
//                        // Get the protocol instance from the destination peer.
//                        PulpProtocol dstProto = (PulpProtocol) peer.getProtocol(pulpID);
//                        // Get the peer's correct, large BigInteger ID from its protocol instance.
//                        BigInteger dstId = dstProto.getNodeId();
//                        // =================================================
//
//                        int start = part * partSize;
//                        int end   = Math.min(dimLen, start + partSize);
//
//                        byte[][] slice = sendingRow
//                                ? Arrays.copyOfRange(blk.getRowData(shardIndex),    start, end)
//                                : Arrays.copyOfRange(blk.getColumnData(shardIndex), start, end);
//
//                        int uid = shardUID(sendingRow, shardIndex, part);
//
//                        Message msg = createMessage(
//                                uid, Message.MSG_DATA,
//                                this.nodeId, dstProto.nodeId,
//                                topic.topicID,
//                                slice,
//                                sendingRow,
//                                shardIndex,
//                                part,
//                                0,
//                                -1);
//
//                        // Now we pass the correct BigInteger ID.
//                        publishMessage(msg, dstId, pulpID);
//
//                        // PULP push: advertise this piece to a small random set (IHAVE)
//                        if (self != null) seedMessage(self, pulpID, uid, null);
//                        rememberCustodian(sendingRow, shardIndex, dstId);
//
//                        /* track coverage */
//                        int dstIndex = ((GeneralNode) peer).getIndex();
//
//                        if (!blockRecipients.get(dstIndex)) {      // first time in THIS block
//                            blockRecipients.set(dstIndex);
//                            newCustodiansThisBlock++;
//                        }
//                        globalRecipients.set(dstIndex);            // update global coverage
//
//
//                        // In PulpProtocol.java, inside the shardingBasedDistribution() method's inner loop
//                        System.out.printf(
//                                "[SHARD->NODE] topic=%s  %s idx=%d part=%02d/%02d  -> node=%s (src=%s, dest=%s)%n",
//                                topic.topicID,
//                                sendingRow ? "ROW" : "COL",
//                                shardIndex,
//                                part,
//                                divisions - 1,
//                                dstId.toString(16).substring(0, 4),
//                                msg.src.toString(16).substring(0, 4),   // Add the source ID from the message
//                                msg.dest.toString(16).substring(0, 4)   // Add the destination ID from the message
//                        );
//                        // In PulpProtocol.java, inside the shardingBasedDistribution() method's inner loop
//
//                        System.out.printf(
//                                "[SHARD->NODE] topic=%s %s idx=%d part=%02d/%02d -> node=%s (src=%s, dest=%s) shard=%s%d(%d/%d)%n",
//                                topic.topicID,
//                                sendingRow ? "ROW" : "COL",
//                                shardIndex,
//                                part,
//                                divisions - 1,
//                                dstId.toString(16).substring(0, 4),
//                                msg.src.toString(16).substring(0, 4),
//                                msg.dest.toString(16).substring(0, 4),
//                                sendingRow ? "row" : "col", // The shard's axis (row/col)
//                                shardIndex + 1,                 // The shard's index (e.g., 92)
//                                part,                       // The current part number (e.g., 4)
//                                divisions                   // The total number of parts (e.g., 16)
//                        );
//
//                        long bytes = Arrays.stream(slice).mapToInt(a -> a.length).sum();
//                        totalDataTransmitted += bytes;
//                    }
//                }
//
//                if (sendingRow) { globalRow++; rowsSent++; } else { globalCol++; colsSent++; }
//                if (rowsPerTopic == colsPerTopic) sendRowNext = !sendRowNext;
//            }
//        }
//
//        System.out.printf("[SEED] Finished: rows=%d  cols=%d%n", globalRow, globalCol);
//
//        System.out.printf(
//                "[COVERAGE GENERAL] new custodians this block: %d   |   total custodians: %d / %d (%.1f %%)%n",
//                newCustodiansThisBlock,
//                globalRecipients.cardinality(),  Configuration.getInt("NUMBER_OF_VALIDATORS"),
//                100.0 * globalRecipients.cardinality() / Configuration.getInt("NUMBER_OF_VALIDATORS")
//        );
//
//        System.out.printf(
//                "[COVERAGE PER SHARD] new custodians this block: %d   |   total custodians per shards: %d / %d (%.1f %%)%n",
//                newCustodiansThisBlock,
//                globalRecipients.cardinality(),  Configuration.getInt("NUMBER_OF_VALIDATORS"),
//                (100.0 * globalRecipients.cardinality() / Configuration.getInt("NUMBER_OF_VALIDATORS")) / Configuration.getInt("ROW_OR_COLUMN_HOLDERS_PER_TOPIC")
//        );
//
//        recipientsThisRound = 0;   // reset counter for the next block
//
//    }

private void shardingBasedDistribution() {
    Node self = peersim.PULP.CustomDistribution.networkNodes.get(this.nodeId);
    int pid = this.pulpID;

    final int divisions = NUMBER_OF_ROW_OR_COLUMN_HOLDERS_PER_TOPIC;
    final int kCopies = Math.max(1, Configuration.getInt("K_COPIES", 1));
    final int rcCfg = Configuration.getInt("NUMBER_OF_ROWS_AND_COLS_IN_A_TOPIC", 2);

    int globalRow = 0, globalCol = 0;

    for (Topic topic : CustomDistribution.topics.values()) {
        int rowsPerTopic = rcCfg / 2;
        int colsPerTopic = rcCfg / 2;

        List<Node> members = new ArrayList<>(topic.getMembers());
        if (members.isEmpty()) continue;

        // This loop distributes the actual data (hop 0)
        for (int r = 0; r < rowsPerTopic && globalRow < Configuration.getInt("NUMBER_OF_ROWS"); r++, globalRow++) {
            distributeInitialData(self, pid, members, true, globalRow, divisions, kCopies, topic);
        }
        for (int c = 0; c < colsPerTopic && globalCol < Configuration.getInt("NUMBER_OF_COLUMNS"); c++, globalCol++) {
            distributeInitialData(self, pid, members, false, globalCol, divisions, kCopies, topic);
        }
    }
    System.out.printf("[SEED] Finished: rows=%d cols=%d%n", globalRow, globalCol);
}

    private void distributeInitialData(Node self, int pid, List<Node> members, boolean isRow, int index, int divisions, int kCopies, Topic topic) {
        int dimLen = isRow ? Configuration.getInt("NUMBER_OF_ROWS") : Configuration.getInt("NUMBER_OF_COLUMNS");
        int partSize = dimLen / divisions;

        for (int part = 0; part < divisions; part++) {
            Collections.shuffle(members, CommonState.r);

            byte[][] slice = isRow
                    ? Arrays.copyOfRange(block.getRowData(index), part * partSize, Math.min(dimLen, (part + 1) * partSize))
                    : Arrays.copyOfRange(block.getColumnData(index), part * partSize, Math.min(dimLen, (part + 1) * partSize));

            int uid = shardUID(isRow, index, part);
            byte[] flatSlice = flatten(slice); // FIX: Flatten the data into a 1D array

            // FIX: Proposer stores a copy of the data for itself
            addToLocal(uid, flatSlice);

            // Send the data to the initial custodians (hop 0)
            for (int copy = 0; copy < kCopies; copy++) {
                Node peer = members.get(copy);
                PulpProtocol dstProto = (PulpProtocol) peer.getProtocol(pid);
                BigInteger dstId = dstProto.getNodeId();
                Message msg = createMessage(uid, Message.MSG_DATA, this.nodeId, dstId, topic.topicID, flatSlice, isRow, index, part, 0, -1);
                publishMessage(msg, dstId, pid);
            }

            // Send metadata-only advertisements to start the gossip (hop 1)
            seedMessage(self, pid, uid, null);
        }
    }
    /** Helper method to flatten a 2D byte array into a 1D byte array. */
    private byte[] flatten(byte[][] data) {
        int totalLength = 0;
        for (byte[] array : data) {
            totalLength += array.length;
        }
        byte[] result = new byte[totalLength];
        int offset = 0;
        for (byte[] array : data) {
            System.arraycopy(array, 0, result, offset, array.length);
            offset += array.length;
        }
        return result;
    }

}
