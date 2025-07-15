package peersim.PULP;

import peersim.core.*;
import peersim.config.*;
import peersim.cdsim.CDProtocol;
import java.math.BigInteger;
import java.util.*;

/**
 * <h1>HeartbeatManager</h1>
 * Lightweight, dependency‑free liveness tracker that piggy‑backs on the
 * traffic the Pulp protocol already exchanges (Cyclon shuffles +
 * IWANT/IHAVE/DATA pulls).  Every time a node sees any valid Pulp
 * message from a peer it should call {@link #notifyContact} so we can
 * stamp the time of last activity.
 * <p>
 * A peer is <em>suspected dead</em> if no packet has been observed for
 * <code>timeout</code> milliseconds – by default three times
 * <em>τ<sub>pull,max</sub></em> (3 × 30 s = 90 s), which is conservative but
 * matches the paper’s evaluation setup.
 * </p>
 * <p>
 * The class is a stand‑alone {@link CDProtocol}.  You can attach it to
 * every PeerSim node exactly like any other protocol and hand a
 * reference to your {@code PulpProtocol} implementation via the setter
 * that is already present there:
 * </p>
 * <pre>
 *  HeartbeatManager hb = (HeartbeatManager) n.getProtocol(hbPid);
 *  ((PulpProtocol) n.getProtocol(pulpPid)).setHeartbeatManager(hb);
 * </pre>
 * <p>
 * Then, inside <em>PulpProtocol</em> you sprinkle a single line
 * <code>heartbeatManager.notifyContact(peerId);</code> in the following
 * spots:
 * <ul>
 *   <li>right before you send a message (outbound contact),</li>
 *   <li>in <code>handlePush</code>, <code>handlePull</code> and
 *       <code>handleReply</code> once you have verified the sender.</li>
 * </ul>
 * That’s it – no extra network traffic, no timers to tune.
 *
 * @author ChatGPT
 */
public class HeartbeatManager implements Protocol, CDProtocol {

    /* --- configuration keys --- */
    private static final String PAR_TIMEOUT = "timeout"; // milliseconds

    /* --- immutable parameters --- */
    /** Inactivity threshold before a peer is suspected failed. */
    private final long timeout;

    /* --- per‑node runtime state --- */
    private final Map<BigInteger, Long> lastSeen = new HashMap<>();

    /* ------------------------------------------------------------------ */
    /*  construction / cloning                                            */
    /* ------------------------------------------------------------------ */

    public HeartbeatManager(String prefix) {
        // default: 3 × τ_pull,max = 90 s if not specified
        timeout = Configuration.getLong(prefix + '.' + PAR_TIMEOUT, 90_000);
    }

    @Override
    public Object clone() {
        try {
            HeartbeatManager cp = (HeartbeatManager) super.clone();
            cp.lastSeen.putAll(this.lastSeen);
            return cp;
        } catch (CloneNotSupportedException e) {
            throw new AssertionError(e);
        }
    }

    /* ------------------------------------------------------------------ */
    /*  Public API used by PulpProtocol                                    */
    /* ------------------------------------------------------------------ */

    /** Record that we have just <em>communicated with</em> {@code peerId}. */
    public void notifyContact(BigInteger peerId) {
        lastSeen.put(peerId, CommonState.getTime());
    }

    /** @return {@code true} if {@code peerId} has been heard from within
     *         the timeout window. */
    public boolean isAlive(BigInteger peerId) {
        Long t = lastSeen.get(peerId);
        return t != null && (CommonState.getTime() - t) < timeout;
    }

    /** The current set of peers that have <em>timed‑out</em> (read‑only). */
    public Set<BigInteger> suspected() {
        long now = CommonState.getTime();
        Set<BigInteger> dead = new HashSet<>();
        for (var e : lastSeen.entrySet()) {
            if (now - e.getValue() >= timeout) dead.add(e.getKey());
        }
        return Collections.unmodifiableSet(dead);
    }

    /* ------------------------------------------------------------------ */
    /*  Periodic housekeeping: purge very old entries so the map doesn’t   */
    /*  grow forever (runs once per cycle).                                */
    /* ------------------------------------------------------------------ */

    @Override
    public void nextCycle(Node n, int pid) {
        long now = CommonState.getTime();
        // remove entries that have been dead for > 2 × timeout
        lastSeen.entrySet().removeIf(e -> now - e.getValue() >= 2 * timeout);
    }
}
