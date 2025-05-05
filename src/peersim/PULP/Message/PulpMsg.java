/*  ┌─────────────────────────────────────────────────────────────┐
    │  PULP message types for PeerSim (JDK‑only implementation)   │
    └─────────────────────────────────────────────────────────────┘ */
package peersim.PULP.Message;

import peersim.GossipSub.SimpleEvent;
import peersim.core.Node;
import java.util.Arrays;

/** Abstract base carrying the common header fields. */
public abstract class PulpMsg extends SimpleEvent {

    /* -------------------------------------------------------- */
    /** Sequential 64‑bit message identifier (per JVM). */
    private static long ID_GEN = 0;

    public final long   id      = ID_GEN++;
    public final long   ttl;            // remaining hops (PUSH only)
    public final Node   src;
    public final Node   dst;
    public final long[] window;         // trading window piggy‑back
    public final byte[] payload;        // may be null for control msgs

    protected PulpMsg(int type, long ttl, Node src, Node dst,
                      long[] window, byte[] payload) {
        super(type);
        this.ttl     = ttl;
        this.src     = src;
        this.dst     = dst;
        this.window  = window == null ? null : Arrays.copyOf(window, window.length);
        this.payload = payload;         // caller may hand in null
    }

    /* fast clone for retransmissions – copies header only  */
    public abstract PulpMsg dupFor(Node newDst);

    /* helper for pretty printing -------------------------------- */
    public String toString() {
        return getClass().getSimpleName() +
                "[id=" + id + ", ttl=" + ttl +
                ", src=" + src.getID() + ", dst=" + dst.getID() + "]";
    }
}




