package peersim.PULP;

import peersim.config.Configuration;
import peersim.core.CommonState;
import peersim.core.Control;
import peersim.core.Network;
import peersim.core.Node;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;

/**
 * PulpObserver — snapshot CSV dumper
 *
 * Columns:
 * Time,Node ID,Sample Arrival Times,Sample RTT Times,Min Sample RTT,Avg Sample RTT,Max Sample RTT,
 * Total Seed Parts Received,Seed Part Arrival Times,Seed Part RTT Times,Min Seed Part RTT,Avg Seed Part RTT,Max Seed Part RTT,Avg. Bandwidth
 *
 * Scheduling: configure this Control to run ONCE at a specific time using the Scheduler "at" parameter:
 *
 *   control.pulpobs peersim.PULP.PulpObserver
 *   control.pulpobs.protocol pulp
 *   control.pulpobs.outfile CSV_OUT/pulp-observer.csv
 *   control.pulpobs.at 3999          # <-- runs exactly once at t=3999
 *
 * (See peersim.core.Scheduler: supports 'at', 'from', 'step', 'until', 'FINAL')
 */
public final class PulpObserver implements Control {

    private static final String PAR_PROTOCOL  = "protocol";
    private static final String PAR_OUTFILE   = "outfile";
    private static final String PAR_DELIMITER = "delimiter";
    private static final String PAR_APPEND    = "append";

    private final int pulpPid;
    private final String outFile;
    private final char delimiter;
    private final boolean append;

    private static final int amountValidators = Configuration.getInt("NUMBER_OF_VALIDATORS", 16384);

    public PulpObserver(String prefix) {
        this.pulpPid = Configuration.getPid(prefix +"." + PAR_PROTOCOL);
        this.outFile = Configuration.contains(prefix + "." + PAR_OUTFILE)
                ? Configuration.getString(prefix + "." + PAR_OUTFILE)
                : null;
        String delimStr = Configuration.contains(prefix + "." + PAR_DELIMITER)
                ? Configuration.getString(prefix + "." + PAR_DELIMITER)
                : ",";
        this.delimiter = delimStr.isEmpty() ? ',' : delimStr.charAt(0);
        this.append = Configuration.contains(prefix + "." + PAR_APPEND) && Configuration.getBoolean(prefix + "." + PAR_APPEND, false);
    }

    @Override
    public boolean execute() {
        int pushOnly = 0, pullOnly = 0, both = 0, none = 0;

        long now = CommonState.getTime();
        try {
            if (outFile == null || outFile.isEmpty()) {
                // Print to STDOUT
                System.out.println(header());
                for (int i = 0; i < amountValidators; i++) {
                    Node n = Network.get(i);
                    String line = lineForNode(now, n);
                    System.out.println(line);
                }
            } else {
                Path p = Paths.get(outFile);
                if (!append || !Files.exists(p)) {
                    // (re)write header
                    Files.createDirectories(p.getParent());
                    try (BufferedWriter w = Files.newBufferedWriter(p, StandardCharsets.UTF_8)) {
                        w.write(header());
                        w.newLine();
                    }
                }
                try (BufferedWriter w = Files.newBufferedWriter(p, StandardCharsets.UTF_8,
                        java.nio.file.StandardOpenOption.CREATE,
                        java.nio.file.StandardOpenOption.APPEND)) {
                    for (int i = 0; i < Network.size(); i++) {
                        Node n = Network.get(i);
                        w.write(lineForNode(now, n));
                        w.newLine();
                    }
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("PulpObserver failed to write output: " + e.getMessage(), e);
        }

//        for (int i = 0; i < Network.size(); i++) {
//            PulpProtocol p = (PulpProtocol) Network.get(i).getProtocol(pulpPid);
////            boolean push = p.gotPush();
////            boolean pull = p.gotPull();
//
//            if (push && pull)      both++;
//            else if (push)         pushOnly++;
//            else if (pull)         pullOnly++;
//            else                   none++;
//        }

        System.out.printf(
                "[SUMMARY] pushOnly=%d  pullOnly=%d  both=%d  none=%d%n",
                pushOnly, pullOnly, both, none
        );
        return false;
    }

    private String header() {
        return String.join(String.valueOf(delimiter),
                "Time",
                "Node ID",
                "Sample Arrival Times",
                "Total Sample Received",
                "Sample RTT Times",
                "Min Sample RTT",
                "Avg Sample RTT",
                "Max Sample RTT",
                "Total Seed Parts Received",
                "Seed Part Arrival Times",
                "Seed Part RTT Times",
                "Min Seed Part RTT",
                "Avg Seed Part RTT",
                "Max Seed Part RTT",
                "Avg. Bandwidth",
                "Sample Arrival (id@time)",
                "Seed Part Arrival (id@time)"
        );
    }

    private String lineForNode(long now, Node n) {
        Object o = n.getProtocol(pulpPid);
        if (!(o instanceof PulpProtocol)) {
            throw new IllegalStateException("Protocol at pid " + pulpPid + " is not PulpProtocol on node " + n.getID());
        }
        PulpProtocol pp = (PulpProtocol) o;

        List<Long> sampleArrivals = getLongList(pp,
                "getSampleArrivalTimes", "sampleArrivalTimes");
        int totalSampleReceived = sampleArrivals.size();
        List<Long> sampleRTTs = getLongList(pp,
                "getSampleRTTTimes", "getSampleRTTs", "getSampleRttTimes",
                "sampleRTTTimes", "sampleRTTs", "sampleRttTimes");

        List<Long> seedArrivals = getLongList(pp,
                "getSeedPartArrivalTimes", "getSeedArrivalTimes", "seedPartArrivalTimes", "seedArrivalTimes");
        List<Long> seedRTTs = getLongList(pp,
                "getSeedPartRTTTimes", "getSeedRTTTimes", "getSeedRTTs", "getSeedRttTimes",
                "seedPartRTTTimes", "seedRTTTimes", "seedRTTs", "seedRttTimes");

        long bytesRx = getLong(pp, "getBytesRx", "getBytesIn", "getTotalBytesIn", "bytesRx", "bytesIn", "totalBytesIn");
        long bytesTx = getLong(pp, "getBytesTx", "getBytesOut", "getTotalBytesOut", "bytesTx", "bytesOut", "totalBytesOut");

        String sampleArrivalsStr = csvQuote(joinTimes(sampleArrivals));
        String totalSampleReceivedStr = csvQuote(String.valueOf(totalSampleReceived));
        String sampleRTTsStr     = csvQuote(joinTimes(sampleRTTs));
        Stat sS = stat(sampleRTTs);

        int totalSeedParts = seedArrivals.size();
        String seedArrivalsStr = csvQuote(joinTimes(seedArrivals));
        String seedRTTsStr     = csvQuote(joinTimes(seedRTTs));
        Stat sP = stat(seedArrivals);

        double avgBandwidth = 0.0;
        java.util.Map<Long, Long> sampleArrivalsIdAt = getLongMap(pp,
                "getSampleArrivalTimeById", "sampleArrivalTimeById");
        java.util.Map<Long, Long> seedArrivalsIdAt = getLongMap(pp,
                "getSeedArrivalTimeById", "seedArrivalTimeById");
        if (now > 0) {
            avgBandwidth = (bytesRx + bytesTx) / (double) now;
        }

        return String.join(String.valueOf(delimiter),
                String.valueOf(now),
                String.valueOf(n.getID()),
                sampleArrivalsStr,
                totalSampleReceivedStr,
                sampleRTTsStr,
                String.valueOf(sS.min),
                String.format(Locale.ROOT, "%.3f", sS.avg),
                String.valueOf(sS.max),
                String.valueOf(totalSeedParts),
                seedArrivalsStr,
                seedRTTsStr,
                String.valueOf(sP.min),
                String.format(Locale.ROOT, "%.3f", sP.avg),
                String.valueOf(sP.max),
                String.format(Locale.ROOT, "%.6f", avgBandwidth),
                formatIdAtTime(sampleArrivalsIdAt),
                formatIdAtTime(seedArrivalsIdAt)
        );

//        "Time",
//                "Node ID",
//                "Sample Arrival Times",
//                "Total Sample Received",
//                "Sample RTT Times",
//                "Min Sample RTT",
//                "Avg Sample RTT",
//                "Max Sample RTT",
//                "Total Seed Parts Received",
//                "Seed Part Arrival Times",
//                "Seed Part RTT Times",
//                "Min Seed Part RTT",
//                "Avg Seed Part RTT",
//                "Max Seed Part RTT",
//                "Avg. Bandwidth",
//                "Sample Arrival (id@time)",
//                "Seed Part Arrival (id@time)"
    }

    /** Join a list of longs as semicolon-separated string (empty if none) */
    private String joinTimes(List<Long> vals) {
        if (vals == null || vals.isEmpty()) return "";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < vals.size(); i++) {
            if (i > 0) sb.append(';');
            sb.append(vals.get(i));
        }
        return sb.toString();
    }

    private static final class Stat {
        long min;
        long max;
        double avg;
    }

    /** Compute min/avg/max (avg=0 for empty list). */
    private Stat stat(List<Long> vals) {
        Stat s = new Stat();
        if (vals == null || vals.isEmpty()) {
            s.min = 0; s.max = 0; s.avg = 0.0;
            return s;
        }
        long min = Long.MAX_VALUE, max = Long.MIN_VALUE, sum = 0;
        for (long v : vals) {
            if (v < min) min = v;
            if (v > max) max = v;
            sum += v;
        }
        s.min = min;
        s.max = max;
        s.avg = sum / (double) vals.size();
        return s;
    }

    // --- reflection helpers that tolerate both getters and public fields ---

    private List<Long> getLongList(Object obj, String... candidates) {
        // Try getters first
        for (String name : candidates) {
            try {
                var m = obj.getClass().getMethod(name);
                Object r = m.invoke(obj);
                var list = convertToLongList(r);
                if (list != null) return list;
            } catch (NoSuchMethodException ignored) {
            } catch (Throwable t) {
                // fall through to fields
            }
        }
        // Try fields
        for (String name : candidates) {
            try {
                var f = obj.getClass().getField(name);
                Object r = f.get(obj);
                var list = convertToLongList(r);
                if (list != null) return list;
            } catch (NoSuchFieldException ignored) {
            } catch (Throwable t) {
                // ignore and continue
            }
        }
        return new ArrayList<>();
    }

    private long getLong(Object obj, String... candidates) {
        // Try getters first
        for (String name : candidates) {
            try {
                var m = obj.getClass().getMethod(name);
                Object r = m.invoke(obj);
                if (r instanceof Number) return ((Number) r).longValue();
                if (r != null && r.getClass() == long.class) return (Long) r;
            } catch (NoSuchMethodException ignored) {
            } catch (Throwable t) {
            }
        }
        // Try fields
        for (String name : candidates) {
            try {
                var f = obj.getClass().getField(name);
                Object r = f.get(obj);
                if (r instanceof Number) return ((Number) r).longValue();
                if (r != null && r.getClass() == long.class) return (Long) r;
            } catch (NoSuchFieldException ignored) {
            } catch (Throwable t) {
            }
        }
        return 0L;
    }

    private List<Long> convertToLongList(Object r) {
        if (r == null) return null;
        if (r instanceof List) {
            List<?> raw = (List<?>) r;
            List<Long> out = new ArrayList<>(raw.size());
            for (Object o : raw) {
                if (o instanceof Number) out.add(((Number) o).longValue());
            }
            return out;
        }
        if (r instanceof Collection) {
            Collection<?> c = (Collection<?>) r;
            List<Long> out = new ArrayList<>(c.size());
            for (Object o : c) {
                if (o instanceof Number) out.add(((Number) o).longValue());
            }
            return out;
        }
        if (r instanceof long[]) {
            long[] arr = (long[]) r;
            List<Long> out = new ArrayList<>(arr.length);
            for (long v : arr) out.add(v);
            return out;
        }
        if (r instanceof int[]) {
            int[] arr = (int[]) r;
            List<Long> out = new ArrayList<>(arr.length);
            for (int v : arr) out.add((long) v);
            return out;
        }
        return null;
    }

    /** CSV quoting for fields that may contain delimiters/newlines. */
    private String csvQuote(String s) {
        if (s == null) return "";
        boolean need = s.indexOf(delimiter) >= 0 || s.indexOf('\n') >= 0 || s.indexOf('\r') >= 0 || s.indexOf('"') >= 0;
        if (!need) return s;
        String esc = s.replace("\"", "\"\"");
        return "\"" + esc + "\"";
    }
    private java.util.Map<Long, Long> getLongMap(Object obj, String... candidates) {
        for (String name : candidates) {
            try {
                var m = obj.getClass().getMethod(name);
                Object r = m.invoke(obj);
                var map = convertToLongMap(r);
                if (map != null) return map;
            } catch (NoSuchMethodException ignored) {
            } catch (Throwable t) {}
        }
        for (String name : candidates) {
            try {
                var f = obj.getClass().getField(name);
                Object r = f.get(obj);
                var map = convertToLongMap(r);
                if (map != null) return map;
            } catch (NoSuchFieldException ignored) {
            } catch (Throwable t) {}
        }
        return new java.util.HashMap<>();
    }

    @SuppressWarnings("unchecked")
    private java.util.Map<Long, Long> convertToLongMap(Object r) {
        if (r == null) return null;
        if (r instanceof java.util.Map) {
            java.util.Map<?,?> raw = (java.util.Map<?,?>) r;
            java.util.Map<Long, Long> out = new java.util.HashMap<>();
            for (var e : raw.entrySet()) {
                Object k = e.getKey();
                Object v = e.getValue();
                Long kk = (k instanceof Number) ? ((Number)k).longValue() : null;
                Long vv = (v instanceof Number) ? ((Number)v).longValue() : null;
                if (kk != null && vv != null) out.put(kk, vv);
            }
            return out;
        }
        return null;
    }

    private String formatIdAtTime(java.util.Map<Long, Long> m) {
        if (m == null || m.isEmpty()) return "";
        java.util.List<java.util.Map.Entry<Long, Long>> entries = new java.util.ArrayList<>(m.entrySet());
        entries.sort(java.util.Map.Entry.comparingByValue());
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (var e : entries) {
            if (!first) sb.append(';');
            first = false;
            sb.append(e.getKey()).append('@').append(e.getValue());
        }
        return csvQuote(sb.toString());
    }

}
