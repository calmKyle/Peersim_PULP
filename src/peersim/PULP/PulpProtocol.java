package peersim.PULP;

import peersim.PULP.SimpleEvent;
import peersim.core.*;
import peersim.config.*;
import peersim.edsim.EDSimulator;
import peersim.transport.Transport;
import peersim.transport.UnreliableTransport;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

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


    // ---- Per-shard first-arrival times (for observer) ----
    public final Map<Long, Long> sampleArrivalTimeById = new HashMap<>();
    public final Map<Long, Long> seedArrivalTimeById   = new HashMap<>();
    public Map<Long, Long> getSampleArrivalTimeById(){ return sampleArrivalTimeById; }
    public Map<Long, Long> getSeedArrivalTimeById(){ return seedArrivalTimeById; }



    // ---- Observer-visible logs ----
    public final List<Long> seedPartArrivalTimes = new ArrayList<>();
    public final List<Long> seedPartRTTTimes     = new ArrayList<>();
    public final List<Long> sampleArrivalTimes   = new ArrayList<>();
    public final List<Long> sampleRTTTimes       = new ArrayList<>();
    public final List<Long> receivedShardIds     = new ArrayList<>();
    private final Map<Long, Long> iwantSentAt    = new HashMap<>();

    public List<Long> getSeedPartArrivalTimes(){ return seedPartArrivalTimes; }
    public List<Long> getSeedPartRTTTimes(){ return seedPartRTTTimes; }
    public List<Long> getSampleArrivalTimes(){ return sampleArrivalTimes; }
    public List<Long> getSampleRTTTimes(){ return sampleRTTTimes; }
    public List<Long> getReceivedShardIds(){ return receivedShardIds; }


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
    private final Set<Long>      history;        // all ids we ever saw
    private final RingBuffer     tradingWindow;  // last winSz ids
    private final Deque<Long>    missing;        // ids we know we lack
    private final Map<Long,byte[]> localStore;   // id → payload (optional)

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
    public final Map<String, Set<Node>> localMesh  = new HashMap<>();
    public final Map<String, Set<Node>> gossipMesh = new HashMap<>();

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

    @Override public Object clone(){
        try{
            PulpProtocol cp = (PulpProtocol)super.clone();
            cp.history.addAll(history);
            cp.tradingWindow.copyFrom(tradingWindow);
            cp.missing.addAll(missing);
            cp.localStore.putAll(localStore);
            cp.pulpID = this.pulpID;
            return cp;
        }catch(CloneNotSupportedException e){
            throw new AssertionError(e); }
    }

    /* ===================================================== active cycle */
    @Override public void nextCycle(Node n,int pid){
        long now = CommonState.getTime();

        /* -- block producer fires ------------------------------------- */
        if (isBlockProposerNode && now >= nextProduce) {
            produceBlock(n, pid);          // helper defined below
            nextProduce += produceInt;
        }

        if(now>=nextPull)  {
            long[] want = pickMissing(8);
            if (want.length > 0) {
                sendIWANT(n, pid, want);
            }
            nextPull=now+pullPeriod;
        }
        if(now-lastAdjust>=adjustInt){
            adjustPullPeriod();
            lastAdjust=now;
        }
    }

    /* ------------------------------------------------ produce one new block */
    private void produceBlock(Node self, int pid) {

        long now        = CommonState.getTime();
        long patchStart = now - (now % (3 * SLOT_MS));   // 12 s patch origin
        long seedAt     = patchStart;                    // slot 0  (t … t+4 s)
        long sampleAt   = seedAt + SLOT_MS;             // slot 1  (t+4 … t+8 s)

        EDSimulator.add(seedAt   - now,
                new SimpleEvent(EVT_SEED),   self, pid);
        EDSimulator.add(sampleAt - now,
                new SimpleEvent(EVT_SAMPLE), self, pid);

        nextProduce = patchStart + 3 * SLOT_MS;         // next patch
    }

    // When > now, we’re inside the SEED (push) window; otherwise we’re in SAMPLE (pull)
    private long seedWindowUntil = Long.MIN_VALUE;

    /** Called by HeartbeatManager at the start of the short push window. */
    private void enterSeedWindow(Node self, int pid, long slot) {
        long now = CommonState.getTime();
        // Read the configured seed window length; default to 150 ticks if not set
        long seedLen = Configuration.getLong("control.heartbeat.seedWindowLen", 150);
        seedWindowUntil = now + seedLen;

        // (Optional) If you originate content here, you can kick seeding for new IDs.
        // Example: for(long cid: newlyOriginatedIDsThisSlot()) seedMessage(self, pid, cid);
    }

    /** Called by HeartbeatManager when we switch to the pull-only window. */
    private void enterSampleWindow(Node self, int pid, long slot) {
        // Close the push window
        seedWindowUntil = Long.MIN_VALUE;

        // (Optional) kick a pull round immediately so nodes don’t wait for their timer
        tryKickPull(self, pid);
    }

    /** Tiny helper: send a small IWANT batch for IDs currently missing. */
    private void tryKickPull(Node self, int pid) {
        if (missing == null || missing.isEmpty()) return;

        // Pull up to this many IDs right now (tweak as you like)
        final int MAX_PULL = 8;

        int n = Math.min(MAX_PULL, missing.size());
        long[] want = new long[n];

        int i = 0;
        for (Long id : missing) {
            if (i >= n) break;
            want[i++] = id;
        }

        // If your protocol has a different helper, replace sendIWANT(...) with it
        try {
            sendIWANT(self, pid, want);
        } catch (Throwable ignore) {
            // If you don’t have a sendIWANT helper, you can enqueue your own IWANT message here
            // or just remove this call; the periodic pull will still run.
        }
    }



    /* =================================================== event handler */
    @Override
    public void processEvent(Node n, int pid, Object ev) {

        /* initialise cached protocol id once */
        if (pulpID < 0) pulpID = pid;


        /* ─────────────────────────────────────────────
         *  0.  Phase events (seed/sample)
         * ──────────────────────────────────────────── */
        if (ev instanceof SimpleEvent) {
            SimpleEvent se = (SimpleEvent) ev;
            if (se.getType() == EVT_SEED) {
                enterSeedWindow(n, pid, se.getSlot());
                return;
            }
            if (se.getType() == EVT_SAMPLE) {
                enterSampleWindow(n, pid, se.getSlot());
                return;
            }
        }
        /* ─────────────────────────────────────────────
         *  1.  Gossip-layer protocol messages
         * ──────────────────────────────────────────── */
        if (ev instanceof Message m) {
            switch (m.getType()) {
                case Message.MSG_IHAVE:
                    onIHAVE(n, pid, m);
                    break;

                case Message.MSG_IWANT:
                    onIWANT(n, pid, m);
                    break;

                case Message.MSG_DATA:
                    onDATA(n, pid, m);
                    break;

                /* block proposer has created a new block/shards  */
                case Message.MSG_BLOCK_PROPOSER:
                    shardingBasedDistribution();
            }
            return;
        }

    }


    private int estimateNetworkSize(Node self) {
        // cheap fallback: use current overlay size – good enough for simulation
        return Network.size();
    }

    private int computeTTL(int nEst) {
        //   c_est = 1 - (1 - FANOUT / nEst)^TTL     ⇒
        //   TTL   = ceil( log(1-c_est) / log(1-F/n) )
        double fOverN = (double) fanout / nEst;
        double ttl = Math.log(1.0 - coverage) /
                Math.log(1.0 - fOverN);
        return (int) Math.max(1, Math.ceil(ttl));
    }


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

        /* 1. choose TTL */
        int nEst = estimateNetworkSize(self);
        int ttl  = computeTTL(nEst);

        /* 2. fire the first IHAVE wave (Algorithm 1, lines 4-7) */
        fanoutIHAVE(self, pid, cid, ttl);
    }

    /* ----------------------------------------------------- PUSH (IHAVE) */
    private void onIHAVE(Node self,int pid,Message ihave){
        long cid = ihave.id;
        if(history.contains(cid)){ mergeTW(ihave); return; }


//        addToLocal(cid, ihave.body instanceof byte[] ? (byte[])ihave.body : null);          // first reception

        if (ihave.body instanceof byte[]) {
            addToLocal(cid, (byte[]) ihave.body);
        }

        missing.remove(cid);                     // in case we had already missed it
        mergeTW(ihave);                               // piggy-backed window

        int ttlLeft = (int) ihave.typeID - 1;
        if(ttlLeft>0) fanoutIHAVE(self,pid,cid,ttlLeft);
    }

    /* --------------------------------------------------- PULL request */
    private void onIWANT(Node self,int pid,Message iwant){
        long[] req = (long[]) iwant.body;
        List<DataChunk> chunks = new ArrayList<>();

        for(long id : req){
            byte[] dat = localStore.get(id);
            if(dat!=null) chunks.add(new DataChunk(id,dat));
        }

        if(chunks.isEmpty()){ uselessPulls++; return; }

        /* craft DATA + TW */
        Message data = new Message(Message.MSG_DATA, toByteArray(chunks) ,0);
        data.id   = chunks.get(0).id;   // first piece id (for stats only)
        data.src  = BigInteger.valueOf(self.getID());
        data.dest = iwant.src;
        data.setExtra(new TWExtra(tradingWindow.snapshot(), peersim.core.CommonState.getTime()));

        Node dst = peersim.PULP.CustomDistribution.networkNodes.get(iwant.src);
        if(dst!=null) send(self,dst,pid,data);

        usefulPulls++;
    }

    /* ---------------------------------------------------- PULL reply */

//    private void onDATA(Node self,int pid,Message data){
//        // 1) store payload (if present)
//        long cid = data.id;
//        byte[] payload = (data.body instanceof byte[]) ? (byte[]) data.body : null;
//        addToLocal(cid, payload);
//        missing.remove(cid);
//
//        // 2) merge sender’s trading window ⇒ enqueue unknown ids for pull
//        long[] tw = (long[]) data.getExtra();
//        if (tw != null) {
//            for (long id : tw) {
//                if (!history.contains(id) && !missing.contains(id)) {
//                    missing.addLast(id);
//                }
//            }
//        }
//    }

    private void onDATA(Node self,int pid,Message data){
        long now = CommonState.getTime();
        long cid = data.id;

        boolean wasMissing = missing.contains(cid); // capture BEFORE storing
        byte[] payload = (data.body instanceof byte[]) ? (byte[]) data.body : null;

        // Store, update local state
        addToLocal(cid, payload);
        missing.remove(cid);

        // Merge sender’s trading window
        long[] tw = null;
        long sentAt = -1L;
        Object ex = data.getExtra();
        if (ex instanceof TWExtra) {
            tw = ((TWExtra) ex).tw;
            sentAt = ((TWExtra) ex).sentAt;
        } else if (ex instanceof long[]) {
            tw = (long[]) ex;
        }
        if (tw != null) {
            for (long id : tw) {
                if (!history.contains(id) && !missing.contains(id)) {
                    missing.addLast(id);
                }
            }
        }

        // Log shard id + arrival classification
        receivedShardIds.add(cid);

        if (wasMissing) {
            // SAMPLE (pull reply)
            sampleArrivalTimes.add(now);
            sampleArrivalTimeById.putIfAbsent(cid, now);
            Long t0 = iwantSentAt.remove(cid);
            if (t0 != null && now >= t0) {
                sampleRTTTimes.add(now - t0);
            }
        } else {
            // SEED (initial custodial/push delivery)
            seedPartArrivalTimes.add(now);
            seedArrivalTimeById.putIfAbsent(cid, now);
            if (sentAt > 0 && now >= sentAt) {
                seedPartRTTTimes.add(now - sentAt);
            }
        }
    }


    /* ===================================================== SENDERS  */

    private long[] pickMissing(int max) {
        if (missing == null || missing.isEmpty()) return new long[0];
        int n = Math.min(max, missing.size());
        long[] out = new long[n];
        int i = 0;
        for (Long id : missing) {
            if (i >= n) break;
            out[i++] = id;
        }
        return out;
    }

    /** periodic pull */
    private void sendIWANT(Node self,int pid,  long[] wantIds){
        long __now = CommonState.getTime();
        if (wantIds != null) {
            for (long __id : wantIds) {
                iwantSentAt.putIfAbsent(__id, __now);
            }
        }

        if(missing.isEmpty()){ uselessPulls++; return; }

        int k=Math.min(fanout,missing.size());
        long[] want=new long[k];
        for(int i=0;i<k;i++){
            want[i]=missing.pollFirst();
            missing.addLast(want[i]);          // rotate — round-robin
        }

        Node peer = randomPeer(self);
        if(peer==null) return;

        Message iwant = new Message(Message.MSG_IWANT, want, 0);
        iwant.src  = BigInteger.valueOf(self.getID());
        iwant.dest = BigInteger.valueOf(peer.getID());
        send(self,peer,pid,iwant);
    }



    /** fan-out push: ONE wave, no recursion */
    private void fanoutIHAVE(Node self, int pid, long cid, int ttlLeft) {

        if (ttlLeft <= 0) return;                 // stop when TTL is 0

        long[] tw = tradingWindow.snapshot();     // payload to piggy-back

        /* optional, single debug line */
//        if (isDEBUG)
        System.out.printf("[SEED] cid=%d fanout=%d TTL=%d%n",
                cid, fanout, ttlLeft);

        for (Node peer : samplePeers(self, fanout)) {
//            Message ih = new Message(Message.MSG_IHAVE, tw, ttlLeft);
            Message ih = new Message(Message.MSG_IHAVE, null, ttlLeft);
            ih.id   = cid;
            ih.src  = BigInteger.valueOf(self.getID());
            ih.dest = BigInteger.valueOf(peer.getID());
//            ih.setExtra(tw);
            ih.setExtra(new TWExtra(tradingWindow.snapshot(), CommonState.getTime()));
            send(self, peer, pid, ih);
//            System.out.println("[SEND SEED] cid=%d src=%f --> dest=%f", cid, ih.src,  ih.dest);
        }
    }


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
        missing.remove(id);
        if(payload != null) localStore.put(id, payload);
    }

    private void addSeen(long id){
        history.add(id); tradingWindow.add(id);
    }

//    private void mergeTW(Message m){
//        long[] tw = (long[]) m.getExtra();   // TW should be in 'extra' for DATA; for IHAVE we’ll set it too
//        if (tw == null && m.body instanceof long[]) {
//            // backwards-compat: some IHAVE previously put TW in body
//            tw = (long[]) m.body;
//        }
//        if (tw != null) {
//            for (long id : tw) {
//                if (!history.contains(id) && !missing.contains(id)) {
//                    missing.addLast(id);      // we know ABOUT it, but we don't have it yet
//                }
//            }
//        }
//    }

    private void mergeTW(Message m){
        long[] tw = null;
        Object ex = m.getExtra();
        if (ex instanceof TWExtra) {
            tw = ((TWExtra) ex).tw;
        } else if (ex instanceof long[]) {
            tw = (long[]) ex;
        } else if (m.body instanceof long[]) {
            // backward compatibility: older messages used body for TW
            tw = (long[]) m.body;
        }
        if (tw != null) {
            for (long id : tw) {
                if (!history.contains(id) && !missing.contains(id)) {
                    missing.addLast(id);    // learned via TW → schedule pull
                }
            }
        }
        // If this IHAVE did not include the payload for its own ID, mark it missing
        if (m.getType() == Message.MSG_IHAVE && !(m.body instanceof byte[])) {
            if (!history.contains(m.id) && !missing.contains(m.id)) {
                missing.addLast(m.id);
            }
        }else if (m.body instanceof long[]) {
            // backward compatibility: older messages used body for TW
            tw = (long[]) m.body;
        }
        if (tw != null) {
            for (long id : tw) {
                if (!history.contains(id) && !missing.contains(id)) {
                    missing.addLast(id);    // learned via TW → schedule pull
                }
            }
        }
        // If this IHAVE did not include the payload for its own ID, mark it missing
        if (m.getType() == Message.MSG_IHAVE && !(m.body instanceof byte[])) {
            if (!history.contains(m.id) && !missing.contains(m.id)) {
                missing.addLast(m.id);
            }
        }
    }

    /* tiny transport shim */
    private void send(Node src,Node dst,int pid,Message msg){
        Transport t=(Transport)src.getProtocol(tid);
        t.send(src,dst,msg,pid);
    }

    private Node randomPeer(Node self){
        if(Network.size()<2) return null;
        Node n;
        do n=Network.get(CommonState.r.nextInt(Network.size()));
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

        /* 3 ─ Resolve PeerSim nodes and obtain the constant link latency */
        Node src  = CustomDistribution.networkNodes.get(this.nodeId);
        Node dst  = CustomDistribution.networkNodes.get(dstId);
        if (dst == null) return;                       // should not happen

        UnreliableTransport tr =
                (UnreliableTransport) Network.prototype.getProtocol(tid);
        long latency = tr.getLatency(src, dst);

        /* 4 ─ Schedule delivery in the global event queue; that’s all. */
        EDSimulator.add(latency, msg, dst, pid);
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
    private void shardingBasedDistribution() {
        Node self = peersim.PULP.CustomDistribution.networkNodes.get(this.nodeId);
        int pid = this.pulpID < 0 ? -1 : this.pulpID;


        final int divisions = NUMBER_OF_ROW_OR_COLUMN_HOLDERS_PER_TOPIC;
        final int kCopies   = Math.max(1, Configuration.getInt("K_COPIES", 1));
        final int rcCfg     = Configuration.getInt("NUMBER_OF_ROWS_AND_COLS_IN_A_TOPIC", 2);

        boolean nextTopicIsRow = true;
        int globalRow = 0, globalCol = 0;
        Block blk = block;

        for (Topic topic : CustomDistribution.topics.values()) {

            int rowsPerTopic, colsPerTopic;
            if (rcCfg == 1) {
                rowsPerTopic = nextTopicIsRow ? 1 : 0;
                colsPerTopic = nextTopicIsRow ? 0 : 1;
                nextTopicIsRow = !nextTopicIsRow;
            } else {
                rowsPerTopic = rcCfg / 2;
                colsPerTopic = rowsPerTopic;
            }

            System.out.printf(
                    "[SHARD-DIST] divisions=%d  k=%d  rows/cols per %s = %d/%d%n",
                    divisions, kCopies, topic.topicID, rowsPerTopic, colsPerTopic);

            List<Node> members = topic.getMembers().isEmpty()
                    ? List.of(CustomDistribution.blockProposerNode)
                    : new ArrayList<>(topic.getMembers());

            if (members.size() < divisions * kCopies) {
                System.err.printf("[WARN] %s: only %d members – expected ≥ %d%n",
                        topic.topicID, members.size(), divisions * kCopies);
                return;
            }

            int rowsSent = 0, colsSent = 0;
            boolean sendRowNext = true;

            while (rowsSent < rowsPerTopic || colsSent < colsPerTopic) {

                boolean sendingRow = sendRowNext
                        ? rowsSent < rowsPerTopic
                        : colsSent >= colsPerTopic;

                int shardIndex = sendingRow ? globalRow : globalCol;
                int dimLen = sendingRow
                        ? Configuration.getInt("NUMBER_OF_ROWS")
                        : Configuration.getInt("NUMBER_OF_COLUMNS");

                if (shardIndex >= dimLen) break;

                int partSize = dimLen / divisions;

                Collections.shuffle(members, CommonState.r);

                for (int part = 0; part < divisions; part++) {
                    for (int copy = 0; copy < kCopies; copy++) {

                        Node   peer = members.get(part * kCopies + copy);
                        BigInteger dstId = BigInteger.valueOf(peer.getID());

                        PulpProtocol dst = (PulpProtocol) peer.getProtocol(pulpID);
                        int start = part * partSize;
                        int end   = Math.min(dimLen, start + partSize);

                        byte[][] slice = sendingRow
                                ? Arrays.copyOfRange(blk.getRowData(shardIndex),    start, end)
                                : Arrays.copyOfRange(blk.getColumnData(shardIndex), start, end);

                        int uid = shardUID(sendingRow, shardIndex, part);

                        Message msg = createMessage(
                                uid, Message.MSG_DATA,
                                this.nodeId, dst.nodeId,
                                topic.topicID,
                                slice,
                                sendingRow,
                                shardIndex,
                                part,
                                0,
                                -1);

                        publishMessage(msg, dstId, pulpID);
                        // PULP push: advertise this piece to a small random set (IHAVE)
                        if (self != null) seedMessage(self, pulpID, uid, null);
                        rememberCustodian(sendingRow, shardIndex, dstId);

                        /* track coverage */
                        int dstIndex = ((GeneralNode) peer).getIndex();

                        if (!blockRecipients.get(dstIndex)) {      // first time in THIS block
                            blockRecipients.set(dstIndex);
                            newCustodiansThisBlock++;
                        }
                        globalRecipients.set(dstIndex);            // update global coverage

                        System.out.printf(
                                "[SHARD->NODE] topic=%s  %s idx=%d part=%02d/%02d  -> node=%s%n",
                                topic.topicID,
                                sendingRow ? "ROW" : "COL",
                                shardIndex,
                                part, divisions - 1,
                                dstId.toString(16));

                        long bytes = Arrays.stream(slice).mapToInt(a -> a.length).sum();
                        totalDataTransmitted += bytes;
                    }
                }

                if (sendingRow) { globalRow++; rowsSent++; } else { globalCol++; colsSent++; }
                if (rowsPerTopic == colsPerTopic) sendRowNext = !sendRowNext;
            }
        }

        System.out.printf("[SEED] Finished: rows=%d  cols=%d%n", globalRow, globalCol);

        System.out.printf(
                "[COVERAGE GENERAL] new custodians this block: %d   |   total custodians: %d / %d (%.1f %%)%n",
                newCustodiansThisBlock,
                globalRecipients.cardinality(),  Configuration.getInt("NUMBER_OF_VALIDATORS"),
                100.0 * globalRecipients.cardinality() / Configuration.getInt("NUMBER_OF_VALIDATORS")
        );

        System.out.printf(
                "[COVERAGE PER SHARD] new custodians this block: %d   |   total custodians per shards: %d / %d (%.1f %%)%n",
                newCustodiansThisBlock,
                globalRecipients.cardinality(),  Configuration.getInt("NUMBER_OF_VALIDATORS"),
                (100.0 * globalRecipients.cardinality() / Configuration.getInt("NUMBER_OF_VALIDATORS")) / Configuration.getInt("ROW_OR_COLUMN_HOLDERS_PER_TOPIC")
        );

        recipientsThisRound = 0;   // reset counter for the next block

        long now = CommonState.getTime();
        for (int i = 0; i < Network.size(); i++) {
            Node v = Network.get(i);
            // the SimpleEvent class already exists use its int-kind constructor
            EDSimulator.add(HALF_SLOT_MS, new SimpleEvent(EVT_SAMPLE), v, pulpID);
        }

    }


}
