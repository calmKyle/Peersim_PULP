package peersim.pulp;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.zip.GZIPOutputStream;
import peersim.config.Configuration;

/** Observation at delivery time. No random draws, protocol events or modeled bytes. */
final class ArrivalObserver {
    private static BufferedWriter events;
    static String stem;
    static BufferedWriter gzip(String filename) throws IOException {
        return new BufferedWriter(new OutputStreamWriter(new GZIPOutputStream(
                Files.newOutputStream(Path.of(filename)), 65536), StandardCharsets.UTF_8), 65536);
    }
    static String output() {
        String file=Configuration.getString("OUTPUT");
        return Setup.slots==1 ? file : file.replaceFirst("(?i)\\.csv$","")+"-slot"+Setup.slot+".csv";
    }
    static void open() {
        stem = output().replaceFirst("(?i)\\.csv$", "");
        try {
            events = gzip(stem + "-arrivals.csv.gz");
            events.write("time_ms,node,sender,event,item_type,item_id,axis,line,part,row,column,matched_custody,duplicate,send_ms,delivery_delay_ms,sample_request_ms,sample_rtt_ms\n");
        } catch (IOException ex) { throw new UncheckedIOException(ex); }
    }
    static void close() throws IOException { events.close(); }

    static final class Times {
        final StringJoiner values = new StringJoiner("; ");
        int count;
        long min=Long.MAX_VALUE, max=Long.MIN_VALUE, sum;
        void add(long t) {
            values.add(Long.toString(t));
            count++; sum+=t; min=Math.min(min,t); max=Math.max(max,t);
        }
        public String toString() { return count==0 ? "[]" : values.toString(); }
        String stats() {
            return count==0 ? ",," : min+","+((double)sum/count)+","+max;
        }
    }
    static final class Hits {
        long first, last;
        int count;
        void add(long now) {
            if(count==0) first=now;
            last=now; count++;
        }
    }
    final Map<Integer,Hits> items=new LinkedHashMap<>(), cells=new LinkedHashMap<>();
    final Times seeds=new Times(), seedDelay=new Times(), parts=new Times(), partDelay=new Times();
    final Times remote=new Times(), rtt=new Times(), available=new Times();
    int asks, timedOut, local, extraCells;

    void record(int node,int sender,String event,int id,long sent,long request,boolean cell) {
        long now=Setup.time();
        Map<Integer,Hits> records=cell ? cells : items;
        Hits h=records.computeIfAbsent(id,k->new Hits());
        boolean duplicate=h.count>0;
        h.add(now);
        boolean shard=Setup.das && !cell;
        int line=shard ? id/Setup.parts : -1;
        boolean match=shard && line==Setup.lineOf(node);
        if(event.equals("producer_seed")) { seeds.add(now); seedDelay.add(now-sent); }
        if(match && !duplicate) { parts.add(now); partDelay.add(now-sent); }
        if(cell) {
            if(!duplicate) {
                available.add(now);
                if(request>=0) { remote.add(now); rtt.add(now-request); } else local++;
            } else extraCells++;
        }
        String axis=shard ? (line<Setup.dim ? "row" : "column") : "";
        String type=cell ? "cell" : shard ? "shard" : "message";
        String coords=cell ? ","+id/Setup.dim+","+id%Setup.dim : ",,";
        try {
            events.write(now+","+node+","+sender+","+event+","+type+","+id+","+axis+","+
                    (shard ? Integer.toString(line%Setup.dim) : "")+","+
                    (shard ? Integer.toString(id%Setup.parts) : "")+coords+","+match+","+duplicate+","+
                    (sent<0 ? "," : sent+","+(now-sent))+","+
                    (request<0 ? "," : request+","+(now-request))+"\n");
        } catch(IOException ex) { throw new UncheckedIOException(ex); }
    }
    void writeCounts(BufferedWriter out,int node) throws IOException {
        writeCounts(out,node,Setup.das ? "shard" : "message",items);
        writeCounts(out,node,"cell",cells);
    }
    private void writeCounts(BufferedWriter out,int node,String kind,Map<Integer,Hits> m) throws IOException {
        for(var entry:m.entrySet()) {
            Hits h=entry.getValue();
            out.write(node+","+kind+","+entry.getKey()+","+h.first+","+h.last+","+h.count+","+(h.count-1)+"\n");
        }
    }
}
