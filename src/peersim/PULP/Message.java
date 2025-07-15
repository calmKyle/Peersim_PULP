package peersim.PULP;

import peersim.GossipSub.SimpleEvent;
import java.math.BigInteger;

/**
 * Single message type for the three PULP verbs:
 *   IHAVE (push), IWANT (pull request), DATA (pull reply).
 *
 * The one-size-fits-all header keeps the code path identical for every packet
 * while still exposing the fields the protocol actually uses.
 */
public final class Message extends SimpleEvent {

    /* ───────────── verb identifiers ───────────── */
    public static final int MSG_IHAVE = 1;   // carries trading-window only
    public static final int MSG_IWANT = 2;   // carries long[] of missing IDs
    public static final int MSG_DATA  = 3;   // carries byte[][] payload (+ TW)

    /* ───────────── header fields ──────────────── */
    /** Monotonically increasing local sequence number (helps debugging). */
    public long id;

    /** Logical sender / destination ids (optional, never used by PeerSim). */
    public BigInteger src, dest;

    /**
     * Re-used header slot:
     * * IHAVE → remaining TTL
     * * IWANT / DATA → always 0
     */
    public long typeID;

    /* ───────────── payload ────────────────────── */
    /** Main body: trading-window (long[]), IWANT list (long[]), DATA bytes[ ][ ]. */
    public Object body;

    /** Optional piggy-back field (used for trading-window on DATA). */
    private Object extra;

    /* ───────────── static id generator ────────── */
    private static long ID_GEN = 0;

    /* ───────────── constructors ───────────────── */
    /** Rarely used empty DATA frame. */
    public Message() { this(MSG_DATA, null, 0); }

    public Message(int kind, Object body) { this(kind, body, 0); }

    public Message(int kind, Object body, long typeID) {
        super(kind);          // SimpleEvent remembers the kind
        this.id     = ID_GEN++;
        this.typeID = typeID;
        this.body   = body;
    }

    /* ───────────── helpers ────────────────────── */
    public void   setExtra(Object x) { this.extra = x; }
    public Object getExtra()        { return extra;    }

    /** Light clone when the same packet must be fanned-out to many peers. */
    public Message copyFor(BigInteger newDest) {
        Message m  = new Message(this.type, this.body, this.typeID);
        m.id       = this.id;     // keep content-id identical
        m.src      = this.src;
        m.dest     = newDest;
        m.extra    = this.extra;
        return m;
    }

    @Override public String toString() {
        return "Msg#" + id + '(' + verb(type) + ",ttl/typeID=" + typeID + ')';
    }
    private static String verb(int k){
        return k==MSG_IHAVE? "IHAVE" : k==MSG_IWANT? "IWANT" :
                k==MSG_DATA ? "DATA"  : "UNK("+k+')';
    }
}
