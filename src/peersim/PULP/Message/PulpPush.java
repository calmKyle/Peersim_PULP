package peersim.PULP.Message;


import peersim.core.Node;

/** PUSH – data + trading window (fan‑out dissemination). */
public final class PulpPush extends PulpMsg {
    public static final int EVENT_ID = 1;     // unique per simulator run

    public PulpPush(long ttl, Node src, Node dst,
                    long[] window, byte[] payload) {
        super(EVENT_ID, ttl, src, dst, window, payload);
    }
    @Override public PulpMsg dupFor(Node newDst) {
        return new PulpPush(ttl, src, newDst, window, payload);
    }
}