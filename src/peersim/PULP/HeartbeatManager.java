package peersim.PULP;

import peersim.config.Configuration;
import peersim.core.CommonState;
import peersim.core.Control;
import peersim.core.Network;
import peersim.core.Node;
import peersim.edsim.EDSimulator;

/**
 * HeartbeatManager
 *
 * Drives PULP phases by posting per-slot phase events to every node.
 * This is a global Control; it MUST be scheduled in the config (from/step/until or step only).
 *
 * Config (example):
 *
 *   control.heartbeat                   peersim.PULP.HeartbeatManager
 *   control.heartbeat.order             1
 *   control.heartbeat.from              0
 *   control.heartbeat.step              500
 *   control.heartbeat.until             END        # or a concrete time (e.g., 5000)
 *   control.heartbeat.pulp              pulp       # protocol name (maps to protocol.pulp ...)
 *   control.heartbeat.seedWindowLen     150
 *   control.heartbeat.jitter            5
 *
 * Notes:
 * - You can also use "control.heartbeat.protocol pulp" instead of ".pulp".
 * - Execute() returns false so it keeps running per the schedule.
 */
public final class HeartbeatManager implements Control {

    private static final String PAR_PULP   = "3pulp";            // alt: "protocol"
    private static final String PAR_PROTO  = "protocol";        // fallback
    private static final String PAR_SLOT   = "step";            // slot length usually matches scheduler step
    private static final String PAR_SEED   = "seedWindowLen";
    private static final String PAR_JITTER = "jitter";

    private final int  pulpPid;
    private final long seedLen;
    private final long jitter;
    private long slotNo = 0;
    private long lastPostedSlot = -1;


    public HeartbeatManager(String prefix) {
        // Resolve protocol pid robustly
        if (Configuration.contains(prefix + "." + PAR_PULP)) {
            this.pulpPid = Configuration.getPid(prefix + "." + PAR_PULP);
        } else {
            this.pulpPid = Configuration.getPid(prefix + "." + PAR_PROTO);
        }
        // Seed window and optional jitter
        this.seedLen = Configuration.getLong(prefix + "." + PAR_SEED, 150);
        this.jitter  = Configuration.getLong(prefix + "." + PAR_JITTER, 5);
    }

    @Override
    public boolean execute() {
        final long now = CommonState.getTime();
        // Debug banner so you can SEE it runs:
        System.out.printf("[HEARTBEAT] t=%d slot=%d seedLen=%d%n", now, slotNo, seedLen);

        long slotNo = now / seedLen;
        if (slotNo == lastPostedSlot) {
            return false; // already posted for this slot
        }
        lastPostedSlot = slotNo;

        for (int i = 0; i < Network.size(); i++) {
            Node n = Network.get(i);
//            long j1 = (jitter > 0) ? Math.abs(CommonState.r.nextLong() % (jitter + 1)) : 0;
//            long j2 = (jitter > 0) ? Math.abs(CommonState.r.nextLong() % (jitter + 1)) : 0;
            long j1 = CommonState.r.nextInt(Math.max(1, (int) seedLen / 3));
            long j2 = CommonState.r.nextInt(Math.max(1, (int) seedLen / 3));

            // Start short push window
            EDSimulator.add(j1,
                    new SimpleEvent(SimpleEvent.EVT_SEED, slotNo),
                    n, pulpPid);

            // Switch to pull window after seedLen
            EDSimulator.add(seedLen + j2,
                    new SimpleEvent(SimpleEvent.EVT_SAMPLE, slotNo),
                    n, pulpPid);
        }

        slotNo++;
        // Keep running per scheduler
        return false;
    }
}