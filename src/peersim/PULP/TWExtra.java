package peersim.PULP;

/** Extra payload wrapper: carries Trading Window and sender timestamp for RTT */
public final class TWExtra implements java.io.Serializable {
    public final long[] tw;
    public final long sentAt;
    public TWExtra(long[] tw, long sentAt) {
        this.tw = tw;
        this.sentAt = sentAt;
    }
}