package peersim.PULP;

import peersim.core.*;
import peersim.config.*;
import peersim.transport.Transport;

import java.math.BigInteger;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Vanilla PULP implementation: push (IHAVE) + adaptive pull (IWANT/DATA)
 * faithfully following Felber et al., Peer-to-Peer Networking and Applications 5(1), 2012.
 */
public class PulpProtocol implements Protocol, peersim.cdsim.CDProtocol {

    /* ------------------------------------------------- static config keys */
    private static final String PAR_FANOUT   = "fanout";      // default 3
    private static final String PAR_TTL      = "ttl";         // default 3
    private static final String PAR_WINDOW   = "window";      // trading-window length
    private static final String PAR_PULL_MIN = "pullMin";     // ms
    private static final String PAR_PULL_MAX = "pullMax";     // ms
    private static final String PAR_ADJ_INT  = "adjustInt";   // ms
    private static final String PAR_TRANSP   = "transport";

    /* ------------------------------------------------------ final params */
    private final int  fanout, ttl, winSz;
    private final long pullMin, pullMax, adjustInt;
    private final int  tid;              // Transport pid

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
        ttl       = Configuration.getInt (prefix+'.'+PAR_TTL    ,3);
        winSz     = Configuration.getInt (prefix+'.'+PAR_WINDOW ,128);
        pullMin   = Configuration.getLong(prefix+'.'+PAR_PULL_MIN ,200);
        pullMax   = Configuration.getLong(prefix+'.'+PAR_PULL_MAX ,30000);
        adjustInt = Configuration.getLong(prefix+'.'+PAR_ADJ_INT  ,1000);
        tid       = Configuration.getPid (prefix+'.'+PAR_TRANSP);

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
            return cp;
        }catch(CloneNotSupportedException e){ throw new AssertionError(e); }
    }

    /* ===================================================== active cycle */
    @Override public void nextCycle(Node n,int pid){
        long now = CommonState.getTime();

            /* -- block producer fires ------------------------------------- */
                    if (isBlockProposerNode && now >= nextProduce) {
                    produceBlock(n, pid);          // helper defined below
                    nextProduce += produceInt;
                }

        if(now>=nextPull)  { sendIWANT(n,pid);                nextPull=now+pullPeriod; }
        if(now-lastAdjust>=adjustInt){ adjustPullPeriod();     lastAdjust=now;          }
    }

    /* ------------------------------------------------ produce one new block */
    private void produceBlock(Node self, int pid) {
        long   cid     = CID_GEN.incrementAndGet();           // fresh global id
        byte[] payload = ("blk#" + cid).getBytes();           // trivial body – replace at will

        addToLocal(cid, payload);                             // store + enter trading window
        fanoutIHAVE(self, pid, cid, ttl);                     // seed with normal push wave
    }

    /* =================================================== event handler */
//    @Override
    public void processEvent(Node n,int pid,Object ev){
        if(!(ev instanceof Message)) return;
        Message m=(Message)ev;
        switch(m.getType()){
            case Message.MSG_IHAVE: onIHAVE(n,pid,m); break;
            case Message.MSG_IWANT: onIWANT(n,pid,m); break;
            case Message.MSG_DATA : onDATA (n,pid,m); break;
        }
    }

    /* ----------------------------------------------------- PUSH (IHAVE) */
    private void onIHAVE(Node self,int pid,Message ihave){
        long cid = ihave.id;
        if(history.contains(cid)){ mergeTW(ihave); return; }

        /* first time we see this id */
        addToLocal(cid, ihave.body instanceof byte[] ? (byte[])ihave.body : null);
        missing.remove(cid);                     // in case we had already missed it
        mergeTW(ihave);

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
        data.setExtra(tradingWindow.snapshot());

        Node dst = peersim.PULP.CustomDistribution.networkNodes.get(iwant.src);
        if(dst!=null) send(self,dst,pid,data);

        usefulPulls++;
    }

    /* ---------------------------------------------------- PULL reply */
    private void onDATA(Node self,int pid,Message data){
        /* 1. store payload (if you actually need the bytes) */
        long cid = data.id;
        if(!history.contains(cid)) addToLocal(cid, /*payload*/ null);

        /* 2. merge sender’s trading window */
        long[] tw = (long[]) data.getExtra();
        if(tw!=null) for(long id:tw) addSeen(id);
    }

    /* ===================================================== SENDERS  */

    /** periodic pull */
    private void sendIWANT(Node self,int pid){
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

    /** fan-out push */
    private void fanoutIHAVE(Node self,int pid,long cid,int ttlLeft){
        long[] tw = tradingWindow.snapshot();

        for(Node peer: samplePeers(self,fanout)){
            Message ih = new Message(Message.MSG_IHAVE, tw, ttlLeft);
            ih.id   = cid;
            ih.src  = BigInteger.valueOf(self.getID());
            ih.dest = BigInteger.valueOf(peer.getID());
            send(self,peer,pid,ih);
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
        addSeen(id);
        if(payload!=null) localStore.put(id,payload);
    }
    private void addSeen(long id){
        history.add(id); tradingWindow.add(id);
    }
    private void mergeTW(Message m){
        long[] tw = (long[]) m.body;
        if(tw!=null) for(long id:tw) addSeen(id);
        if(m.body==null) missing.add(m.id);        // sender didn’t have data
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
    private static byte[] toByteArray(List<DataChunk> chunks){ return new byte[0]; } // stub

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
}
