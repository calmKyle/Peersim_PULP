package peersim.pulp;

import java.util.*;
import peersim.config.Configuration;
import peersim.core.*;
import peersim.edsim.EDSimulator;

/** Known peer directory. DAS topics contain equal numbers of row and column custodians. */
public final class Setup implements Control {
    static int validators, topics, group, dim, parts, copies, target, payload, cellBytes;
    static int ttl, fanout, historyMs, margin, minPull, maxPull, initial, adjust, retry;
    static int minDelay, maxDelay, count, horizon, deadline;
    static long bps, producerBps;
    static boolean das, cyclon;
    static int viewSize, exchange, shuffleMs;
    static double omission;
    final int pid;
    public Setup(String prefix) { pid = Configuration.getPid(prefix+".protocol"); }
    static int number(String key) { return Configuration.getInt(key); }
    static int directoryPeer(int self) {
        int offset = CommonState.r.nextInt(group-1);
        int start = self / group * group;
        return start + offset + (offset >= self-start ? 1 : 0);
    }
    static int lineOf(int node) {
        int perAxis = dim / topics;
        int local = (node % group) / (group / (2*perAxis));
        return node/group*perAxis + local/2 + (local%2)*dim;
    }
    static int holder(int line) {
        int perAxis = dim/topics, offset = line%dim;
        int lineGroup = group / (2*perAxis);
        return offset/perAxis*group + (2*(offset%perAxis)+line/dim)*lineGroup
                + CommonState.r.nextInt(lineGroup);
    }
    static Pulp protocol(int i, int pid) { return (Pulp)Network.get(i).getProtocol(pid); }
    private static void check(boolean ok, String msg) { if (!ok) throw new IllegalArgumentException(msg); }
    public boolean execute() {
        das = Configuration.getBoolean("DAS");
        validators = Network.size() - (das ? 1 : 0);
        topics = das ? number("TOPICS") : 1;
        check(topics>0 && validators%topics==0, "Uneven topic membership");
        group = validators/topics;
        ttl=number("TTL"); fanout=number("FANOUT");
        historyMs=number("HISTORY_MS"); margin=number("WINDOW_MARGIN_MS");
        minPull=number("MIN_PULL"); maxPull=number("MAX_PULL"); initial=number("INITIAL_PULL");
        adjust=number("ADJUST"); minDelay=number("MIN_DELAY"); maxDelay=number("MAX_DELAY");
        bps=Configuration.getLong("PEER_BPS"); producerBps=Configuration.getLong("PRODUCER_BPS",bps);
        horizon=number("HORIZON"); deadline=number("DEADLINE");
        omission=Configuration.getDouble("OMISSION",0);
        check(minPull>=1 && initial>=minPull && maxPull>=initial && adjust>0 && margin>=0 &&
              historyMs>2L*margin && fanout>0 && fanout<group && ttl>=0 && minDelay>=0 &&
              maxDelay>=minDelay && bps>0 && producerBps>0 && deadline<=horizon &&
              omission>=0 && omission<=1, "Invalid timing, overlay size or rate");
        cyclon = Configuration.getBoolean("CYCLON",false);
        if (cyclon) {
            viewSize = number("VIEW_SIZE"); exchange = number("EXCHANGE"); shuffleMs = number("SHUFFLE_MS");
            check(viewSize>=fanout && viewSize<group && exchange>0 && exchange<=viewSize &&
                  shuffleMs>0 && omission==0, "Invalid Cyclon profile");
        }
        if (das) {
            dim=number("DIM"); parts=number("PARTS"); copies=number("COPIES"); target=number("SAMPLES");
            cellBytes=number("CELL_BYTES"); retry=number("RETRY");
            check(dim>0 && dim<=46340 && parts>0 && dim%parts==0 && parts%2==0 &&
                    dim%topics==0 && group%(2*(dim/topics))==0 && target>0 && target<=dim*dim &&
                    copies>0 && copies<=group && cellBytes>0 && retry>0, "Invalid DAS geometry");
            payload=Math.multiplyExact(cellBytes, dim/parts);
            count=Math.multiplyExact(2*dim, parts);
        } else {
            payload=number("PAYLOAD"); count=number("MESSAGES");
            check(payload>0 && count>0 && number("INTERVAL")>0, "Invalid stream");
        }
        ArrivalObserver.open();
        for (int i=0;i<Network.size();i++) protocol(i,pid).start(i,pid);
        if (das) {
            Pulp builder=protocol(validators,pid);
            // Interleave topics and axes so the upload queue preserves the declared order.
            for (int part=0;part<parts;part++) for (int pos=0;pos<dim;pos++) for(int axis=0;axis<2;axis++) {
                int id=(axis*dim+pos)*parts+part;
                Set<Integer> receivers=new LinkedHashSet<>();
                int base=pos/(dim/topics)*group;
                while(receivers.size()<copies) receivers.add(base+CommonState.r.nextInt(group));
                for(int dest:receivers) builder.send(dest,new Pulp.Seed(id),24L+payload);
            }
        } else {
            for(int id=0;id<count;id++) {
                int source=CommonState.r.nextInt(validators);
                EDSimulator.add((long)id*number("INTERVAL"),new Pulp.Seed(id),Network.get(source),pid);
            }
        }
        return false;
    }
}
