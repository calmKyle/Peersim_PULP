package peersim.PULP;

import peersim.GossipSub.GossipScoringConfig;
import peersim.cdsim.CDProtocol;
import peersim.core.*;
import peersim.config.*;
import peersim.edsim.EDSimulator;
import peersim.transport.Transport;
import peersim.PULP.Message.*;

import java.math.BigInteger;
import java.util.*;

import static peersim.GossipSub.GossipScoringConfig.TOPIC_PARAMS;

/**
 * Fastutil‑free PULP protocol that re‑uses peersim.PULP.Message.
 */
public class PulpProtocol implements Protocol, CDProtocol {

    /* ---------- cfg keys ---------- */
    private static final String PAR_FANOUT    = "fanout";
    private static final String PAR_TTL       = "ttl";
    private static final String PAR_WINDOW    = "window";
    private static final String PAR_PULL_MIN  = "pullMin";
    private static final String PAR_PULL_MAX  = "pullMax";
    private static final String PAR_ADJ_INT   = "adjustInt";
    private static final String PAR_TRANSPORT = "transport";

    /* ---------- immutable params ---------- */
    private final int  fanout, ttl, winSz;
    private final long pullMin, pullMax, adjustInt;
    private final int  tid;                        // transport pid

    /* ---------- per‑node state ---------- */
    private final Set<Long> history;
    private final RingBuffer tradingWindow;
    private final Deque<Long> missing;

    private long pullPeriod, nextPull, lastAdjust;
    private long usefulPulls = 0, uselessPulls = 0;

    public BigInteger nodeId;
    public void setNodeId(BigInteger tmp) {
        this.nodeId = tmp;
    }
    public BigInteger getNodeId() {
        return this.nodeId;
    }

    /*--------Heartbeat Systems---------*/
    private HeartbeatManager heartbeatManager;
    public void setHeartbeatManager(HeartbeatManager hm) {
        this.heartbeatManager = hm;
    }
    
    /*--------Scoring Systems---------*/
    public double computeScore(PeerScoreInfo psi) {
        long nowMs = CommonState.getTime();
        double total = 0.0;

        for (Map.Entry<String, PeerScoreInfo.TopicScores> e : psi.topicScoresMap.entrySet()) {
            String t = e.getKey();
            PeerScoreInfo.TopicScores ts = e.getValue();
            GossipScoringConfig.TopicParam p = TOPIC_PARAMS.getOrDefault(t, GossipScoringConfig.DEFAULT_TOPIC_PARAM);

            /* a) time-in-mesh in **seconds** */
            double secs = (nowMs - psi.timeInMeshStart) / 1000.0;
            double timeScore = p.timeInMeshWeight * Math.min(secs, p.timeInMeshCapSeconds);

            /* first deliveries */
            double first = p.firstMsgWeight *
                    Math.min(ts.firstMessageDeliveries, p.firstMsgCap);

            /* b) mesh deliveries reward / penalty around threshold */
            double meshDelivered = Math.min(ts.meshMsgDelivered, p.meshDeliveriesCap);
            double meshScore = (meshDelivered < p.meshDeliveriesThreshold)
                    ? p.meshDeliveriesWeightUnder *
                    (p.meshDeliveriesThreshold - meshDelivered)
                    : p.meshDeliveriesWeightOver *
                    (meshDelivered - p.meshDeliveriesThreshold);

            /* invalid msgs */
            double invalid = p.invalidMsgWeight * ts.invalidMessages;

            total += p.topicWeight * (timeScore + first + meshScore + invalid);
        }
        psi.cachedScore = total;
        return total;
    }

//    private double score(BigInteger p) {
//        GossipTracer gt = gossipTracer.get(p);
//        if (gt == null || gt.ihaveSeen == 0) return 1.0;   // no history → be fair
//        return (double) gt.iwantSent / gt.ihaveSeen;       // 0 … 1
//    }


    /* ---------- ctor ---------- */
    public PulpProtocol(String prefix) {
        fanout    = Configuration.getInt (prefix+'.'+PAR_FANOUT , 3);
        ttl       = Configuration.getInt (prefix+'.'+PAR_TTL    , 3);
        winSz     = Configuration.getInt (prefix+'.'+PAR_WINDOW ,128);
        pullMin   = Configuration.getLong(prefix+'.'+PAR_PULL_MIN , 200);
        pullMax   = Configuration.getLong(prefix+'.'+PAR_PULL_MAX ,30000);
        adjustInt = Configuration.getLong(prefix+'.'+PAR_ADJ_INT  ,1000);
        tid       = Configuration.getPid (prefix+'.'+PAR_TRANSPORT);

        history        = new HashSet<>(winSz*2);
        tradingWindow  = new RingBuffer(winSz);
        missing        = new ArrayDeque<>();

        long now  = CommonState.getTime();
        pullPeriod = pullMax;
        nextPull   = now + pullPeriod;
        lastAdjust = now;
    }

    @Override public Object clone() {
        try {
            PulpProtocol cp = (PulpProtocol) super.clone();
            cp.history.addAll(history);
            cp.tradingWindow.copyFrom(tradingWindow);
            cp.missing.addAll(missing);
            return cp;
        } catch(CloneNotSupportedException e){ throw new AssertionError(e); }
    }

    /* ===== cycle ===== */
    @Override public void nextCycle(Node n,int pid) {
        long now = CommonState.getTime();

        if(now>=nextPull){ sendPull(n,pid); nextPull = now+pullPeriod; }
        if(now-lastAdjust>=adjustInt){ adaptPullPeriod(); lastAdjust=now; }
    }

    /* ===== events ===== */
    public void processEvent(Node n,int pid,Object ev){
        if(!(ev instanceof Message)) return;
        Message m = (Message) ev;
        switch(m.getType()){
            case Message.MSG_IHAVE: handlePush (n,pid,m); break;
            case Message.MSG_IWANT: handlePull (n,pid,m); break;
            case Message.MSG_DATA : handleReply(n,pid,m); break;
            default: /* ignore others */                   break;
        }
    }

    /* ---------- PUSH ---------- */
    private void handlePush(Node self,int pid,Message m){
        long cid = m.id;                 // content id
        if(history.contains(cid)) return;

        add(cid);                        // mark seen
        if(m.body==null) missing.add(cid);

        /* merge trading windows */
        long[] tw = (long[]) m.body;
        if(tw!=null) for(long id:tw) add(id);

        int remTTL = (int) m.typeID - 1;
        if(remTTL>0) fanoutPush(self,pid,cid,remTTL);
    }

    /* ---------- PULL ---------- */
    /* ───────────── PULL handler ───────────────────────────────── */
    private void handlePull(Node self, int pid, Message m) {

        /* 1. Build the reply payload for every ID we can satisfy */
        long[] req        = (long[]) m.body;          // requested IDs
        List<byte[]> data = new ArrayList<>();

        for (long id : req) {
            if (tradingWindow.contains(id)) {
                // TODO fetch the real byte[] for 'id'
                data.add(new byte[0]);                // placeholder
            }
        }

        /* 2. Nothing to send? – just record a useless pull and return */
        if (data.isEmpty()) {
            uselessPulls++;
            return;
        }

        /* 3. Locate the requester Node via CustomDistribution’s map */
        Node dst = peersim.PULP.CustomDistribution.networkNodes.get(m.src);  // :contentReference[oaicite:0]{index=0}:contentReference[oaicite:1]{index=1}
        if (dst == null) return;   // may have crashed / left

        /* 4. Craft and send the DATA reply */
        byte[][] body = data.toArray(new byte[data.size()][]);  // array‑of‑arrays

        Message reply = new Message(
                Message.MSG_DATA,
                body,          // payload
                0L             // typeID unused for DATA
        );

        reply.id   = -1;                               // or the first content ID
        reply.src  = BigInteger.valueOf(self.getID());
        reply.dest = m.src;                            // original requester

        send(self, dst, pid, reply);
        usefulPulls++;                                 // stats
    }


    /* ---------- DATA ---------- */
    private void handleReply(Node self,int pid,Message m){
        add(m.id); usefulPulls++;
        /* deliver m.body to application here */
    }

    /*  ───────────── senders ─────────────────────────────────────────── */

    /** Periodic pull: send one IWANT to a random neighbour          */
    private void sendPull(Node self, int pid) {

        if (missing.isEmpty()) {                 // nothing to ask for
            uselessPulls++;
            return;
        }

        /* ------- build the IWANT request body ------- */
        int k = Math.min(fanout, missing.size());
        long[] req = new long[k];
        for (int i = 0; i < k; i++) req[i] = missing.poll();

        Node peer = randomPeer(self);
        if (peer == null) return;                // singleton network

        Message iwant = new Message(
                Message.MSG_IWANT,
                req,          // body = array of missing IDs
                0L            // typeID unused for IWANT
        );

        /* sender/receiver addresses = node numeric IDs */
        iwant.src  = BigInteger.valueOf(self.getID());
        iwant.dest = BigInteger.valueOf(peer.getID());

        send(self, peer, pid, iwant);
    }

    /** Fan‑out PUSH (IHAVE) to <fanout> random neighbours            */
    private void fanoutPush(Node self, int pid, long cid, int ttlLeft) {

        long[] tw = tradingWindow.snapshot();     // current trading window

        for (Node peer : samplePeers(self, fanout)) {

            Message ihave = new Message(
                    Message.MSG_IHAVE,
                    tw,          // body carries trading window
                    ttlLeft      // typeID reused as remaining TTL
            );

            ihave.id   = cid;                              // content identifier
            ihave.src  = BigInteger.valueOf(self.getID());
            ihave.dest = BigInteger.valueOf(peer.getID());

            send(self, peer, pid, ihave);
        }
    }


    /* ---------- adaptation ---------- */
    private void adaptPullPeriod(){
        double useless=uselessPulls/(double)(usefulPulls+uselessPulls+1e-6);
        pullPeriod = (useless>0.5)
                ? Math.min(pullMax,(long)(pullPeriod*1.1))
                : Math.max(pullMin,(long)(pullPeriod*0.9));
        usefulPulls=uselessPulls=0;
    }

    /* ---------- helpers ---------- */
    /** Remember a newly learned content‑ID locally (history + window). */
    private void add(long id) {
        history.add(id);
        tradingWindow.add(id);
    }

    /** Thin wrapper around the configured Transport’s send(...). */
    /* ---------- thin wrapper that adapts to your Transport --------------- */
    private void send(Node src, Node dst, int pid, Message msg) {

        Transport t = (Transport) src.getProtocol(tid);      // <tid> is the
        t.send(src, dst, msg, pid);

    /* … otherwise, for the core 1.0.3 signature comment the line above
       and use the one below instead:                               */
        // t.send(src, dst, pid, msg);
    }


    /** Uniformly pick any neighbour except *self*. */
    private Node randomPeer(Node self) {
        if (Network.size() < 2) return null;                 // singleton net
        Node n;
        do {
            n = Network.get(CommonState.r.nextInt(Network.size()));
        } while (n == self);
        return n;
    }

    /** Return <k> distinct random peers (excl. *self*). */
    private List<Node> samplePeers(Node self, int k) {
        List<Node> peers = new ArrayList<>(k);
        while (peers.size() < k) {
            Node n = randomPeer(self);
            if (n != null && !peers.contains(n)) peers.add(n);
        }
        return peers;
    }

    /* ---------- simple long ring buffer ---------- */
    private static final class RingBuffer{
        private final long[] buf; private int head=0,size=0;
        RingBuffer(int cap){ buf=new long[cap]; }
        void add(long x){ if(contains(x))return;
            buf[(head+size)%buf.length]=x;
            if(size<buf.length) size++; else head=(head+1)%buf.length;
        }
        boolean contains(long x){ for(int i=0;i<size;i++)
            if(buf[(head+i)%buf.length]==x) return true; return false; }
        long[] snapshot(){ long[] a=new long[size];
            for(int i=0;i<size;i++) a[i]=buf[(head+i)%buf.length]; return a; }
        void copyFrom(RingBuffer o){ System.arraycopy(o.buf,0,buf,0,buf.length);
            head=o.head; size=o.size; }
    }
}
