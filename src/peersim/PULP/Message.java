package peersim.PULP;

import peersim.PULP.SimpleEvent;
import java.math.BigInteger;

/**
 * Single message type for the three PULP verbs:
 * IHAVE (push), IWANT (pull request), DATA (pull reply).
 *
 * The one-size-fits-all header keeps the code path identical for every packet
 * while still exposing the fields the protocol actually uses.
 */
public final class Message extends SimpleEvent {


    /* ───────────── static id generator ────────── */
    private static long ID_GEN = 0;
    /* ───────────── verb identifiers ───────────── */
    public static final int MSG_IHAVE = 1;   // carries trading-window only
    public static final int MSG_IWANT = 2;   // carries long[] of missing IDs
    public static final int MSG_DATA  = 3;   // carries byte[][] payload (+ TW)
    public static final int MSG_BLOCK_PROPOSER = 4;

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

    protected String messageTopicID;

    protected boolean isRow;

    protected int rowOrColumnNumber;

    protected int partNumber;

    public long messageSendingTime;


    /* ───────────── constructors ───────────────── */
    /** Rarely used empty DATA frame. */
    public Message() { this(MSG_DATA, null, 0); }

    public Message(int kind, Object body) { this(kind, body, 0); }

    // Meta-data
    public Message(long id, int messageType, boolean isRow, int rowOrColumnNumber, int partNo, long typeID) {
        super(messageType);
        this.id = id; // Set the id manually
        this.body = "";
        this.isRow = isRow;
        this.rowOrColumnNumber = rowOrColumnNumber;
        this.partNumber = partNo;
        this.messageSendingTime = 0;
        this.typeID = typeID;
    }

    public Message(int messageType, Object body, boolean isRow, int rowOrColumnNumber, int partNo, long typeID) {
        super(messageType);
        this.id = (ID_GEN++);
        this.body = body;
        this.isRow = isRow;
        this.rowOrColumnNumber = rowOrColumnNumber;
        this.partNumber = partNo;
        this.typeID = typeID;
    }

    public Message(int kind, Object body, long typeID) {
        super(kind);          // SimpleEvent remembers the kind
        this.id     = ID_GEN++;
        this.typeID = typeID;
        this.body   = body;
    }

    public Message(int messageType, boolean isRow, int RoworColNum, int partNo, long typeID) {
        this(messageType, "", isRow, RoworColNum, partNo, typeID);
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
                k==MSG_DATA ? "DATA"  : k==MSG_BLOCK_PROPOSER? "BLOCK_PROPOSER"  :
                        "UNK("+k+')';
    }

    public long size() {
        // Approximate base size for headers, references, and object overhead
        long size = 96;

        // FIX: Check if the body is a 1D byte array and get its length directly.
        if (body instanceof byte[]) {
            size += ((byte[]) body).length;
        }
        else if (body instanceof long[]) {
            size += ((long[]) body).length * 8;
        }

        // You can add more checks here for other body types if needed.
        return size;
    }
}