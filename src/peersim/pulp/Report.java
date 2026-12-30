package peersim.pulp;

import java.io.*;
import peersim.config.Configuration;
import peersim.core.Control;

public final class Report implements Control {
    private final int pid;
    public Report(String prefix) { pid=Configuration.getPid(prefix+".protocol"); }
    public boolean execute() {
        if (Setup.slots>1 && Setup.time()!=Setup.horizon)
            throw new IllegalStateException("Schedule report.from and report.step at HORIZON for multiple slots");
        int honest=0, honestWithin=0, joint=0;
        int ready=0, complete=0, within=0;
        long deliveries=0, pullDeliveries=0, totalBytes=0;
        String path=ArrivalObserver.output();
        try (PrintWriter out=new PrintWriter(new BufferedWriter(new FileWriter(path)));
             BufferedWriter counts=ArrivalObserver.gzip(ArrivalObserver.stem+"-per-data.csv.gz")) {
            ArrivalObserver.close();
            counts.write("node,item_type,item_id,first_ms,last_ms,occurrences,duplicates\n");
            out.println("node,silent,first_custody_part_ms,reconstructed_ms,distinct_samples_complete_ms,by_deadline,unique_items,duplicates,pull_probes,new_items_by_pull,bytes_sent,"+
                    "Time,Node ID,Custody 1,Custody 2,Seed Arrival Times,Seed RTT Times,Min Seed RTT,Avg Seed RTT,Max Seed RTT,"+
                    "Total Sample Req Sent,Total Sample Received,Total Sample Req Timedout,Sample Arrival Times,Min Sample Arrival,Avg Sample Arrival,Max Sample Arrival,"+
                    "Sample RTT Times,Min Sample RTT,Avg Sample RTT,Max Sample RTT,Total Seed Parts Received,Seed Part Arrival Times,Seed Part RTT Times,Min Seed Part RTT,Avg Seed Part RTT,Max Seed Part RTT,"+
                    "Avg Bandwidth,Duplicated_IHAVE,Duplicated_Data,Shards_Amount,Sample Available Times,Local Sample Hits,Duplicate Sample Replies,sampling_start_ms,pull_ticks,empty_replies,duplicate_replies,missing_remaining,missing_expired,last_origin_ttl,slot");
            for(int i=0;i<Setup.validators;i++) {
                Pulp p=Setup.protocol(i,pid);
                boolean onTime=p.sampled>=0 && p.sampled<=Setup.deadline;
                p.expireMissing();
                if (!p.silent) {
                    honest++;
                    if (onTime) {
                        honestWithin++;
                        if(p.reconstructed>=0 && p.reconstructed<=Setup.deadline) joint++;
                    }
                }
                if(p.reconstructed>=0) ready++;
                if(p.sampled>=0) complete++;
                if(onTime) within++;
                deliveries+=p.delivered.cardinality();
                totalBytes+=p.bytes;
                pullDeliveries+=p.pulled;
                out.printf("%d,%b,%d,%d,%d,%b,%d,%d,%d,%d,%d",i,p.silent,p.firstSeed,p.reconstructed,
                        p.sampled,onTime,p.delivered.cardinality(),p.duplicates,p.pulls,p.pulled,p.bytes);
                ArrivalObserver o=p.observer;
                o.writeCounts(counts,i);
                int line=Setup.das ? Setup.lineOf(i) : -1;
                String custody=Setup.das ? (line<Setup.dim ? "row" : "column")+(line%Setup.dim) : "";
                out.println(","+Setup.horizon+","+i+","+custody+",,"+o.seeds+","+o.seedDelay+","+o.seedDelay.stats()+","+
                        o.asks+","+o.remote.count+","+o.timedOut+","+o.remote+","+o.remote.stats()+","+
                        o.rtt+","+o.rtt.stats()+","+o.parts.count+","+o.parts+","+o.partDelay+","+o.partDelay.stats()+","+
                        (Setup.horizon>0 ? Double.toString(p.bytes*8.0/Setup.horizon) : "")+",,"+
                        p.duplicates+","+p.delivered.cardinality()+","+o.available+","+o.local+","+o.extraCells+","+
                        p.samplingStart+","+p.scheduled+","+p.emptyReplies+","+p.duplicateReplies+","+
                        p.missing.size()+","+p.expired+","+p.lastTtl+","+Setup.slot);
            }
            if(out.checkError()) throw new IOException("Write failed");
        } catch(IOException exc) { throw new UncheckedIOException(exc); }
        if(Setup.das) {
            System.out.printf("slot=%d honest=%d honest_sample_by_deadline=%d honest_joint_by_deadline=%d%n",
                    Setup.slot,honest,honestWithin,joint);
            System.out.printf("validators=%d reconstructed=%d samples_complete=%d by_%d_ms=%d producer_bytes=%d%n",
                    Setup.validators,ready,complete,Setup.deadline,within,Setup.protocol(Setup.validators,pid).bytes);
        } else System.out.printf("unique_deliveries=%d possible=%d%n",deliveries,(long)Setup.validators*Setup.count);
        System.out.printf("new_items_by_pull=%d validator_bytes=%d output=%s%n",pullDeliveries,totalBytes,path);
        if (++Setup.slot<Setup.slots) {
            Setup.start=peersim.core.CommonState.getTime();
            for(int i=0;i<=Setup.validators;i++) Setup.protocol(i,pid).resetSlot();
            ArrivalObserver.open();
            Setup.publish(pid);
        }
        return false;
    }
}
