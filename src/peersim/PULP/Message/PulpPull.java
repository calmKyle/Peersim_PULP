package peersim.PULP.Message;

import peersim.core.Node;

/** PULL – request for a set of missing IDs (window may carry them). */
public final class PulpPull extends PulpMsg {
    public static final int EVENT_ID = 2;

    public PulpPull(Node src, Node dst, long[] missingIds) {
        super(EVENT_ID, 0, src, dst, missingIds, null);
    }
    @Override public PulpMsg dupFor(Node newDst) {
        return new PulpPull(src, newDst, window);
    }
}
