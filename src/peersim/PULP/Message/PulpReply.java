package peersim.PULP.Message;


import peersim.core.Node;

/** REPLY – answer to a pull; carries payload + optional window. */
public final class PulpReply extends PulpMsg {
    public static final int EVENT_ID = 3;

    public PulpReply(Node src, Node dst,
                     long[] window, byte[] payload) {
        super(EVENT_ID, 0, src, dst, window, payload);
    }
    @Override public PulpMsg dupFor(Node newDst) {
        return new PulpReply(src, newDst, window, payload);
    }
}
