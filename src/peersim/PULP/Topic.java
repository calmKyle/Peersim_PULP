package peersim.PULP;

import peersim.core.Node;

import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Minimal broadcast topic for vanilla PULP / GossipSub.
 * Every peer can join; no sharding or custody logic here.
 */
public class Topic {

    /** Immutable identifier used as the map key in CustomDistribution. */
    public final String topicID;

    /** Current subscribers (duplicate-free). */
    private final Set<Node> members = new HashSet<>();

    /* ------------------------------------------------------------ */
    public Topic(String topicID) {
        this.topicID = topicID;
    }

    /* ---------------- subscription helpers ---------------------- */
    /** Add a peer to this topic (idempotent). */
    public void addMember(Node n) {
        members.add(n);
    }

    /** Remove a peer again (idempotent). */
    public void removeMember(Node n) {
        members.remove(n);
    }

    /** True iff the peer is already subscribed. */
    public boolean contains(Node n) {
        return members.contains(n);
    }

    /** Unmodifiable read-only view for stats or logging. */
    public Set<Node> getMembers() {
        return Collections.unmodifiableSet(members);
    }

    /* ---------------- identity helpers -------------------------- */
    @Override
    public boolean equals(Object o) {
        if (this == o)                return true;
        if (!(o instanceof Topic))    return false;
        Topic other = (Topic) o;
        return Objects.equals(this.topicID, other.topicID);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topicID);
    }
}
