package peersim.PULP;

import peersim.cdsim.CDProtocol;
import peersim.core.*;
import peersim.config.*;
import peersim.edsim.EDProtocol;
import peersim.edsim.EDSimulator;
import peersim.transport.Transport;

import java.math.BigInteger;
import java.util.*;

/**
 * PULP implementation: push (IHAVE) + adaptive pull (IWANT/DATA)
 * Faithfully following Felber et al., Peer-to-Peer Networking and Applications 5(1), 2012.
 */
public class PulpProtocol implements Protocol, CDProtocol, EDProtocol {

    /* ------------------------------------------------- static config keys */
    private static final String PAR_FANOUT   = "fanout";
    private static final String PAR_COVERAGE = "coverage";
    private static final String PAR_TTL      = "ttl";
    private static final String PAR_WINDOW   = "window";
    private static final String PAR_PULL_MIN = "pullMin";
    private static final String PAR_PULL_MAX = "pullMax";
    private static final String PAR_ADJ_INT  = "adjustInt";
    private static final String PAR_TRANSP   = "transport";

    /* ───────────────────  slot timing  ────────────────────────── */
    private static final long SLOT_MS       = 4000;

    // FIX 1: Defined local constants for events to avoid dependency issues with SimpleEvent
    public static final int EVT_SEED   = 100;   // Arbitrary distinct ID
    public static final int EVT_SAMPLE = 101;   // Arbitrary distinct ID
    public static final int EVT_PULL   = 102;   // Arbitrary distinct ID

    // ---- DAS window + TTL cap ----
    private static final long DAS_WINDOW_MS = Configuration.getLong("protocol.pulp.das_window_ms", 4000);
    private static final int FIXED_TTL = Configuration.getInt("protocol.pulp.ttl", -1);

    // Global tracking (for DAS/Seeding)
    private static final Map<Long, BitSet> IHAVE_SEEN = new HashMap<>();
    private static final Object IHAVE_LOCK = new Object();
    private static final Set<Long> SLOT_CIDS = new HashSet<>();

    /* ------------------------------------------------------ final params */
    public final int  fanout, ttl, winSz;
    private final long pullMin, pullMax, adjustInt;
    private final int  tid;
    private final double coverage;

    public boolean isDEBUG = false;
    private int pulpID = -1 ;

    private static int NUMBER_OF_ROWSCOLS_IN_A_TOPIC = Configuration.getInt("NUMBER_OF_ROWS_AND_COLS_IN_A_TOPIC", 16);
    private static int NUMBER_OF_VALIDATORS_PER_TOPIC = Configuration.getInt("NUMBER_OF_VALIDATORS_PER_TOPIC", 128);
    private static final int NUMBER_OF_ROW_OR_COLUMN_HOLDERS_PER_TOPIC =
            Configuration.getInt("ROW_OR_COLUMN_HOLDERS_PER_TOPIC",
                    (NUMBER_OF_ROWSCOLS_IN_A_TOPIC == 1) ? NUMBER_OF_VALIDATORS_PER_TOPIC :
                            (int)Math.ceil((NUMBER_OF_VALIDATORS_PER_TOPIC / 2.0) / Configuration.getInt("NUMBER_ROWS_OR_COLS_PER_TOPIC")));

    private final int SAMPLE_TARGET = Configuration.getInt("SAMPLE_TARGET", 75);
    private final int IWANT_PER_BATCH   = Configuration.getInt("IWANT_PER_BATCH", 15);

    /* ── DEBUG/ANALYTICS ─────────────────────────────────────────── */
    public long bytesRx = 0;
    public long bytesTx = 0;
    public Map<Long, Long> sampleArrivalTimeById = new HashMap<>();
    public Map<Long, Long> seedArrivalTimeById = new HashMap<>();
    public List<Long> seedPartArrivalTimes = new ArrayList<>();
    public List<Long> seedPartRTTTimes = new ArrayList<>();
    public List<Long> sampleArrivalTimes = new ArrayList<>();
    public List<Long> sampleRTTTimes = new ArrayList<>();
    public List<Long> receivedShardIds = new ArrayList<>();
    private Map<Long, Long> iwantSentAt = new HashMap<>();

    /* ------------------------------------------------------Cache */
    private LinkedHashMap<Long, Message> messageCache = new LinkedHashMap<>();
    protected Map<String, Set<BigInteger>> meshPeersByTopic = new HashMap<>();
    protected Map<String, Set<BigInteger>> topicNodes = new HashMap<>();

    public void setTopicMembersList(String topicName, Set<BigInteger> members) {
        topicNodes.put(topicName, members);
    }

    /* ------------------------------------------------------ per-node state */
    // Hp: History of (recently) received message IDs
    private Set<Long>      history;
    // Tp: Trading window
    private RingBuffer     tradingWindow;
    // missing: Set of message IDs known, but not yet received
    private Deque<Long>    missing;
    // Local storage
    private Map<Long,byte[]> localStore;

    // Adaptation state (Paper Algorithm 1)
    private long pullPeriod;
    private long nextPull;
    private long lastAdjust;
    private long prevMissingSize = 0;
    private long prevUseful = 0;
    private long prevUseless = 0;

    /* ------------------------------------------------------ helper fields */
    private BigInteger nodeId;
    public  void setNodeId(BigInteger id){ nodeId=id; }
    public  BigInteger getNodeId()      { return nodeId; }

    /* ---------- topic-membership state --------------------------------- */
    private final Set<String> subscriptions = new HashSet<>();
    public final Map<String, Set<BigInteger>> localMesh  = new HashMap<>();
    public final Map<String, Set<BigInteger>> gossipMesh = new HashMap<>();

    public boolean isSubscribedToTopic(Topic t) { return subscriptions.contains(t.topicID); }
    public void subscribeTopic(Topic t) { subscriptions.add(t.topicID); }

    /* ------------------------------------------------------ NodeType fields */
    private final long produceInt = Configuration.getLong("produceInt", 10_000);
    private long nextProduce = Long.MAX_VALUE;
    private boolean isBlockProposerNode = false;
    private boolean isValidatorNode = true;
    private boolean isMaliciousNode = false;

    public boolean isBlockProposerNode() { return isBlockProposerNode; }
    public void setBlockProposerNode(boolean isBlockProposerNode) {
        this.isBlockProposerNode = isBlockProposerNode;
        if (isBlockProposerNode) {
            nextProduce = CommonState.getTime() + produceInt;
        }
    }
    public boolean isMaliciousNode() { return isMaliciousNode; }
    public void setMaliciousNode(boolean maliciousNode) { isMaliciousNode = maliciousNode; }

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
        pulpID    = Integer.parseInt(prefix.replaceAll("\\D+",""));

        history        = new HashSet<>(winSz*4);
        tradingWindow  = new RingBuffer(winSz);
        missing        = new ArrayDeque<>();
        localStore     = new HashMap<>();

        long now=CommonState.getTime();
        pullPeriod = pullMax;
        nextPull   = now + pullPeriod;
        lastAdjust = now;
    }

    @Override
    public Object clone() {
        PulpProtocol clone = null;
        try {
            clone = (PulpProtocol) super.clone();
        } catch (CloneNotSupportedException e) { throw new AssertionError(e); }

        clone.history = new HashSet<>(winSz * 4);
        clone.tradingWindow = new RingBuffer(winSz);
        clone.missing = new ArrayDeque<>();
        clone.localStore = new HashMap<>();
        clone.messageCache = new LinkedHashMap<>();

        clone.sampleArrivalTimeById = new HashMap<>();
        clone.seedArrivalTimeById = new HashMap<>();
        clone.iwantSentAt = new HashMap<>();
        clone.seedPartArrivalTimes = new ArrayList<>();
        clone.seedPartRTTTimes = new ArrayList<>();
        clone.sampleArrivalTimes = new ArrayList<>();
        clone.sampleRTTTimes = new ArrayList<>();
        clone.receivedShardIds = new ArrayList<>();

        long now = CommonState.getTime();
        clone.pullPeriod = this.pullMax;
        clone.nextPull = now + clone.pullPeriod;
        clone.lastAdjust = now;

        return clone;
    }

    /* ===================================================== active cycle */
    @Override
    public void nextCycle(Node n, int pid) {
        long now = CommonState.getTime();

        if (isBlockProposerNode && now >= nextProduce) {
            produceBlock(n, pid);
            nextProduce += produceInt;
        }

        if (now - lastAdjust >= adjustInt) {
            adjustPullPeriod();
            lastAdjust = now;
        }
    }

    /* ------------------------------------------------ produce one new block */
    private void produceBlock(Node self, int pid) {
        long now        = CommonState.getTime();
        long patchStart = now - (now % (3 * SLOT_MS));
        long seedAt     = patchStart;
        long sampleAt   = seedAt + SLOT_MS;
        shardingBasedDistribution();

        EDSimulator.add(seedAt   - now, new SimpleEvent(EVT_SEED),   self, pid);
        EDSimulator.add(sampleAt - now, new SimpleEvent(EVT_SAMPLE), self, pid);

        nextProduce = patchStart + 3 * SLOT_MS;
    }

    private void enterSeedWindow(Node self, int pid, long slot) {
        synchronized (IHAVE_LOCK) { SLOT_CIDS.clear(); }
    }

    private void enterSampleWindow(Node self, int pid, long slot) {
        long now = CommonState.getTime();
        // Reset counters for the slot
        prevUseful = 0;
        prevUseless = 0;

        // Kickstart the Pull thread immediately
        nextPull = now;
        // FIX 1: Use local EVT_PULL constant
        EDSimulator.add(0, new SimpleEvent(EVT_PULL, slot), self, pid);
    }

    /* =================================================== event handler */
    @Override
    public void processEvent(Node n, int pid, Object ev) {
        if (pulpID < 0) pulpID = pid;

        /* ── Phase events (seed / sample) ───────────────────────────── */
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
            // FIX 1: Use local EVT_PULL constant
            if (se.getType() == EVT_PULL) {
                long now = CommonState.getTime();
                if (now >= nextPull) {
                    sendIWANT(n, pid);
                    nextPull = now + pullPeriod;
                }
                // Reschedule next tick
                EDSimulator.add(Math.max(1, (int)Math.min(Integer.MAX_VALUE, pullPeriod)),
                        new SimpleEvent(EVT_PULL, se.getSlot()),
                        n, pid);
                return;
            }
        }

        /* ── Transported messages ───────────────────────────────────── */
        if (!(ev instanceof Message)) return;
        Message m = (Message) ev;
        this.bytesRx += m.size();

        switch (m.type) {
            case Message.MSG_IHAVE:          onIHAVE(n, pid, m); break;
            case Message.MSG_IWANT:          onIWANT(n, pid, m); break;
            case Message.MSG_DATA:           onDATA(n, pid, m); break;
            case Message.MSG_BLOCK_PROPOSER: produceBlock(n, pid); break;
        }
    }

    /* -------------------------------------------------------------------------
     * PULP Logic: Push (IHAVE), Pull (IWANT), Reply (DATA)
     * ---------------------------------------------------------------------- */

    /** Seed/Push Phase: Forward to random peers with TTL */
    private void seedMessage(Node self, int pid, long cid, byte[] payload) {
        addToLocal(cid, payload);
        int selfIdx = ((GeneralNode) self).getIndex();
        markSeenIHAVE(cid, selfIdx);
        if (isBlockProposerNode) { synchronized (IHAVE_LOCK) { SLOT_CIDS.add(cid); } }

        int ttl = (FIXED_TTL > 0) ? Math.min(FIXED_TTL, this.ttl) : this.ttl;
        fanoutIHAVE(self, pid, cid, ttl);
    }

    private void onIHAVE(Node self, int pid, Message ihave) {
        mergeTW(ihave);
        long cid = ihave.id;

        if (history.contains(cid)) return;

        // New Message Logic
        addSeen(cid);
        addToLocal(cid, null);
        if (!haveLocal(cid) && !missing.contains(cid)) {
            missing.addLast(cid);
        }

        // Forwarding (Push)
        int ttlLeft = (int) Math.max(0, ihave.typeID - 1);
        if (ttlLeft > 0) {
            fanoutIHAVE(self, pid, cid, ttlLeft);
        }
    }

    private void fanoutIHAVE(Node self, int pid, long cid, int ttlLeft) {
        if (ttlLeft <= 0) return;
        TWExtra twx = new TWExtra(tradingWindow.snapshot(), CommonState.getTime());

        for (Node peer : samplePeers(self, fanout)) {
            PulpProtocol peerProto = (PulpProtocol) peer.getProtocol(pid);
            if(peerProto == null) continue;
            BigInteger peerNodeId = peerProto.getNodeId();
            if (peerNodeId == null) continue;

            Message ih = new Message(Message.MSG_IHAVE, null, ttlLeft);
            ih.id   = cid;
            ih.src  = getNodeId();
            ih.dest = peerNodeId;
            ih.setExtra(twx);

            send(self, peer, pid, ih);
        }
    }

    /**
     * Pull Request: Periodically ask a random peer for missing items.
     */
    private void sendIWANT(Node self, int pid) {
        Node peer = randomPeer(self);
        if (peer == null) return;

        int askSize = Math.min(IWANT_PER_BATCH, missing.size());
        long[] want = new long[askSize];

        if (!missing.isEmpty()) {
            // Simple round robin
            for (int i = 0; i < askSize; i++) {
                long id = missing.pollFirst();
                want[i] = id;
                missing.addLast(id);
            }
        }

        Message m = new Message(Message.MSG_IWANT, want, 0);
        m.src  = getNodeId();
        m.dest = ((PulpProtocol) peer.getProtocol(pid)).getNodeId();
        // Piggyback our TW
        m.setExtra(new TWExtra(tradingWindow.snapshot(), CommonState.getTime()));

        long now = CommonState.getTime();
        for (long id : want) iwantSentAt.putIfAbsent(id, now);

        send(self, peer, pid, m);
    }

    /** Handle Incoming Pull Request */
    private void onIWANT(Node self, int pid, Message iwant) {
        mergeTW(iwant);

        long[] req = (long[]) iwant.body;
        long chosen = -1L;
        byte[] dat  = null;

        for (long id : req) {
            dat = localStore.get(id);
            if (dat != null && tradingWindow.contains(id)) {
                chosen = id;
                break;
            }
        }

        Message reply;
        if (chosen < 0) {
            reply = new Message(Message.MSG_DATA, null, 0);
            reply.id = -1L;
        } else {
            reply = new Message(Message.MSG_DATA, getLocal(chosen), chosen);
            reply.id = chosen;
        }
        reply.src = this.getNodeId();
        reply.dest = iwant.src;
        // Piggyback our TW
        reply.setExtra(new TWExtra(tradingWindow.snapshot(), CommonState.getTime()));

        Node dst = peersim.PULP.CustomDistribution.networkNodes.get(iwant.src);
        if (dst != null) send(self, dst, pid, reply);
    }

    /** Handle Incoming Data (Pull Reply or Push Data) */
    private void onDATA(Node self, int pid, Message data) {
        mergeTW(data);

        // If payload is empty (-1), it was a useless pull or just a TW update
        if (!(data.body instanceof byte[])) {
            if (iwantSentAt.containsKey(data.id)) {
                prevUseless++;
            }
            return;
        }

        boolean fromPull = iwantSentAt.containsKey(data.id);
        if (fromPull) {
            prevUseful++;
            Long t0 = iwantSentAt.remove(data.id);
            if (t0 != null) sampleRTTTimes.add(CommonState.getTime() - t0);
        }

        long cid = data.id;
        if (haveLocal(cid)) return;

        // Store data
        byte[] payload = (byte[]) data.body;
        addToLocal(cid, payload);
        missing.remove(cid);

        if (data.typeID > 0) {
            fanoutIHAVE(self, pid, cid, (int)data.typeID);
        }

        // Analytics
        long now = CommonState.getTime();
        if (this.sampleArrivalTimeById.putIfAbsent(cid, now) == null) {
            this.sampleArrivalTimes.add(now);
            this.receivedShardIds.add(cid);
        }
    }

    /* ===================================================== ADAPTATION */
    private void adjustPullPeriod() {
        long currentMissingSize = missing.size();

        if (currentMissingSize > prevMissingSize) {
            long delta = currentMissingSize - prevMissingSize;
            if (delta > 0) {
                pullPeriod = Math.max(pullMin, adjustInt / delta);
            }
        } else {
            if (currentMissingSize == 0 && prevUseless > prevUseful) {
                pullPeriod = (long) (pullPeriod * 1.1);
            } else {
                pullPeriod = (long) (pullPeriod * 0.9);
            }
        }

        pullPeriod = Math.max(pullMin, Math.min(pullMax, pullPeriod));

        prevUseful = 0;
        prevUseless = 0;
        prevMissingSize = currentMissingSize;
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

    private boolean haveLocal(long id) { return localStore.containsKey(id); }
    private byte[] getLocal(long id) { return localStore.get(id); }

    private void addSeen(long id){
        history.add(id);
        tradingWindow.add(id);
    }

    private void mergeTW(Message m) {
        if (m == null) return;
        Object ex = m.getExtra();
        long[] tw = null;
        if (ex instanceof TWExtra) tw = ((TWExtra) ex).tw;
        else if (ex instanceof long[]) tw = (long[]) ex;

        if (tw != null) {
            for (long id : tw) {
                if (!history.contains(id) && !missing.contains(id)) {
                    missing.addLast(id);
                }
            }
        }
        while (missing.size() > 5000) missing.pollFirst();
    }

    private void send(Node src,Node dst,int pid,Message msg){
        this.bytesTx += msg.size();
        Transport t=(Transport)src.getProtocol(tid);
        t.send(src,dst,msg,pid);
    }

    private Node randomPeer(Node self){
        int sz = Network.size();
        if(sz < 2) return null;
        Node n;
        do n=Network.get(CommonState.r.nextInt(sz)); while(n==self);
        return n;
    }

    private List<Node> samplePeers(Node self,int k){
        List<Node> out=new ArrayList<>(k);
        while(out.size()<k){
            Node n=randomPeer(self);
            if(n!=null && !out.contains(n)) out.add(n);
        }
        return out;
    }

    /* -------------------------------------------------------------------------
     * Structure & DAS
     * --------------------------------------------------------------------- */
    public void publishMessage(Message msg, BigInteger dstId, int pid) {
        if (isMaliciousNode()) return;
        Node src  = CustomDistribution.networkNodes.get(this.nodeId);
        Node dst  = CustomDistribution.networkNodes.get(dstId);
        if (src != null && dst != null) send(src, dst, pid, msg);
    }

    public Message createMessage(long id, int type, BigInteger src, BigInteger dest, String topicID, Object body, boolean isRow, int RowOrColNum, int partNum, long timeStamp, long ackid) {
        Message msg = new Message(id == -1 ? (new Message(type, null).id) : id, type, isRow, RowOrColNum, partNum, 0);
        msg.src = src; msg.dest = dest; msg.messageTopicID = topicID; msg.body = body; msg.timestamp = (id == -1 ? CommonState.getTime() : timeStamp);
        return msg;
    }

    private void shardingBasedDistribution() {
        Node self = peersim.PULP.CustomDistribution.networkNodes.get(this.nodeId);
        int  pid  = (this.pulpID < 0) ? -1 : this.pulpID;
        final int divisions = NUMBER_OF_ROW_OR_COLUMN_HOLDERS_PER_TOPIC;
        final int kCopies = Math.max(1, Configuration.getInt("K_COPIES", 1));
        final int rcCfg = Configuration.getInt("NUMBER_OF_ROWS_AND_COLS_IN_A_TOPIC", 2);
        int globalRow = 0, globalCol = 0;

        for (Topic topic : CustomDistribution.topics.values()) {
            int rowsPerTopic = rcCfg / 2;
            int colsPerTopic = rcCfg / 2;
            List<Node> members = new ArrayList<>(topic.getMembers());
            if (members.isEmpty()) continue;

            for (int r = 0; r < rowsPerTopic && globalRow < Configuration.getInt("NUMBER_OF_ROWS"); r++, globalRow++) {
                distributeInitialData(self, pid, members, true, globalRow, divisions, kCopies, topic);
            }
            for (int c = 0; c < colsPerTopic && globalCol < Configuration.getInt("NUMBER_OF_COLUMNS"); c++, globalCol++) {
                distributeInitialData(self, pid, members, false, globalCol, divisions, kCopies, topic);
            }
        }
    }

    private void distributeInitialData(Node self, int pid, List<Node> members, boolean isRow, int index, int divisions, int kCopies, Topic topic) {
        int dimLen = isRow ? Configuration.getInt("NUMBER_OF_ROWS") : Configuration.getInt("NUMBER_OF_COLUMNS");
        int partSize = dimLen / divisions;
        for (int part = 0; part < divisions; part++) {
            Collections.shuffle(members, CommonState.r);
            // FIX 2: Used CustomDistribution.block instead of just block
            byte[][] slice = isRow ? Arrays.copyOfRange(CustomDistribution.block.getRowData(index), part * partSize, Math.min(dimLen, (part + 1) * partSize))
                    : Arrays.copyOfRange(CustomDistribution.block.getColumnData(index), part * partSize, Math.min(dimLen, (part + 1) * partSize));
            int uid = shardUID(isRow, index, part);
            byte[] flatSlice = flatten(slice);
            addToLocal(uid, flatSlice);

            for (int copy = 0; copy < kCopies; copy++) {
                Node peer = members.get(copy);
                PulpProtocol dstProto = (PulpProtocol) peer.getProtocol(pid);
                Message msg = createMessage(uid, Message.MSG_DATA, this.nodeId, dstProto.getNodeId(), topic.topicID, flatSlice, isRow, index, part, 0, -1);
                publishMessage(msg, dstProto.getNodeId(), pid);
            }
            seedMessage(self, pid, uid, null);
        }
    }

    private static int shardUID(boolean isRow, int index, int part) {
        return (isRow ? 1 << 31 : 0) | ((index & 0x1FF) << 22) | ((part  & 0x1F) << 17);
    }
    private byte[] flatten(byte[][] data) {
        int totalLength = 0;
        for (byte[] array : data) totalLength += array.length;
        byte[] result = new byte[totalLength];
        int offset = 0;
        for (byte[] array : data) { System.arraycopy(array, 0, result, offset, array.length); offset += array.length; }
        return result;
    }
    private static void markSeenIHAVE(long cid, int nodeIndex) {
        synchronized (IHAVE_LOCK) { IHAVE_SEEN.computeIfAbsent(cid, k -> new BitSet(Network.size())).set(nodeIndex); }
    }

    // Tiny helpers
    private static final class RingBuffer {
        private final long[] buf; private int head=0,size=0;
        RingBuffer(int cap){ buf=new long[cap]; }
        void add(long x){ if(contains(x))return; buf[(head+size)%buf.length]=x; if(size<buf.length) size++; else head=(head+1)%buf.length; }
        boolean contains(long x){ for(int i=0;i<size;i++) if(buf[(head+i)%buf.length]==x) return true; return false; }
        long[] snapshot(){ long[] a=new long[size]; for(int i=0;i<size;i++) a[i]=buf[(head+i)%buf.length]; return a; }
    }
}