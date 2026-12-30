package peersim.pulp;

import java.util.*;

import peersim.core.*;
import peersim.edsim.*;

/** Felber et al., Algorithm 1. One instance and one upload queue per PeerSim node. */
public final class Pulp implements EDProtocol {
    enum Tick { PULL, ADJUST, SAMPLES, SHUFFLE }
    record Push(int id, int hops, int[] window) {}
    record Pull(int from, int[] ranked, int[] window) {}
    record Reply(int id, int[] window) {}
    record Ask(int from, int cell, int line, long requested) {}
    record Cell(int id, long requested) {}
    record Delivery(Object payload, int sender, long sent) {}
    ArrivalObserver observer = new ArrivalObserver();
    record Seed(int id) {}

    View view;
    final LinkedHashMap<Integer,Long> history = new LinkedHashMap<>();
    final LinkedHashSet<Integer> missing = new LinkedHashSet<>();
    final LinkedHashMap<Integer,Long> advertised = new LinkedHashMap<>();
    int expired, emptyReplies, duplicateReplies, scheduled, lastTtl=-1;
    long samplingStart=-1;
    Random targets;
    void resetSlot() {
        observer=new ArrivalObserver();
        history.clear();
        missing.clear();
        advertised.clear();
        delivered.clear();
        custody.clear();
        pending.clear();
        useful=useless=previousMissing=duplicates=pulls=pulled=expired=emptyReplies=duplicateReplies=scheduled=0;
        lastTtl=-1;
        firstSeed=reconstructed=sampled=samplingStart=-1;
        bytes=0;
        targets=Setup.splitRandom ? Setup.stream((long)Setup.slot*Setup.validators+index+1) : CommonState.r;
    }
    final BitSet delivered = new BitSet();
    final BitSet custody = new BitSet();
    final Set<Integer> pending = new LinkedHashSet<>();
    int index, pid, useful, useless, previousMissing, duplicates, pulls, pulled;
    long firstSeed = -1, reconstructed = -1, sampled = -1, bytes;
    double freeAt, period;
    boolean silent;
    static final int[] EMPTY = {};
    public Pulp(String prefix) {  }
    public Object clone() { return new Pulp(""); }

    void start(int index, int pid) {
        this.index = index;
        this.pid = pid;
        period = Setup.initial;
        targets=Setup.splitRandom ? Setup.stream(index+1L) : CommonState.r;
        if (Setup.das && index == Setup.validators) return;
        silent = Setup.omission > 0 && Setup.faults.nextDouble() < Setup.omission;
        if (Setup.cyclon) {
            view = new View();
            view.bootstrap(index);
            timer(1 + CommonState.r.nextInt(Setup.shuffleMs), Tick.SHUFFLE);
        }
        timer(1 + CommonState.r.nextInt(Setup.initial), Tick.PULL);
        timer(Setup.adjust, Tick.ADJUST);
    }
    private int peer() { return view == null ? Setup.directoryPeer(index) : view.randomPeer(); }
    private long now() { return Setup.time(); }
    private void timer(long delay, Object event) {
        if (Setup.slots>1 && event==Tick.SAMPLES && now()+delay>=Setup.horizon) return;
        EDSimulator.add(delay, event, Network.get(index), pid);
    }
    void send(int dest, Object event, long size) {
        if (silent) return;
        long rate = Setup.das && index == Setup.validators ? Setup.producerBps : Setup.bps;
        freeAt = Math.max(CommonState.getTime(), freeAt) + size * 8000.0 / rate;
        bytes += size;
        long delay = (long)freeAt - CommonState.getTime() + Setup.minDelay
                + CommonState.r.nextInt(Setup.maxDelay - Setup.minDelay + 1);
        // Charge queued bytes, discard obsolete block traffic at the slot boundary.
        if (Setup.slots>1 && now()+delay>=Setup.horizon &&
                !(event instanceof View.Exchange || event instanceof View.Answer)) return;
        if (event instanceof Seed || event instanceof Push || event instanceof Cell ||
                (event instanceof Reply reply && reply.id >= 0)) {
            event = new Delivery(event,index,now());
        }
        EDSimulator.add(delay, event, Network.get(dest), pid);
    }
    private void expire() {
        Iterator<Long> iter = history.values().iterator();
        while (iter.hasNext() && now() - iter.next() >= Setup.historyMs) iter.remove();
    }
    void expireMissing() {
        var times=advertised.entrySet().iterator();
        while (times.hasNext()) {
            var entry=times.next();
            if (now()-entry.getValue()<Setup.missingMs) break;
            missing.remove(entry.getKey());
            times.remove();
            expired++;
        }
    }
    private int[] window() {
        expire();
        return history.entrySet().stream().filter(e -> tradable(e.getValue()))
                .mapToInt(Map.Entry::getKey).toArray();
    }
    private boolean tradable(long arrival) {
        long age = now() - arrival;
        return age >= Setup.margin && age < Setup.historyMs - Setup.margin;
    }
    private void learn(int[] ids) {
        expireMissing();
        for (int id : ids) if (!delivered.get(id)) {
            // Keep insertion order sorted by the last advertisement.
            missing.add(id);
            advertised.remove(id);
            advertised.put(id,now());
        }
    }
    private boolean accept(int id) {
        if (delivered.get(id)) { duplicates++; return false; }
        delivered.set(id);
        history.put(id, now());
        missing.remove(id);
        advertised.remove(id);
        if (Setup.das && id / Setup.parts == Setup.lineOf(index)) {
            custody.set(id % Setup.parts);
            if (custody.cardinality() >= Setup.threshold && reconstructed < 0) reconstructed = now();
            if (firstSeed < 0) firstSeed = now();
            if (samplingStart < 0 && (!Setup.waitForCustody || reconstructed >= 0)) beginSamples();
        }
        return true;
    }
    void push(int id, int hops) {
        if (!accept(id) || hops <= 0) return;
        int[] w = window();
        Set<Integer> chosen = new LinkedHashSet<>();
        while (chosen.size() < Setup.fanout) chosen.add(peer());
        Push packet = new Push(id, hops - 1, w);
        for (int dest : chosen) send(dest, packet, 24L + Setup.payload + 4L*w.length);
    }
    private void probe() {
        List<Integer> order = new ArrayList<>(missing);
        Collections.shuffle(order, CommonState.r);
        int[] ranked = order.stream().mapToInt(Integer::intValue).toArray();
        int[] w = window();
        send(peer(), new Pull(index, ranked, w), 24L + 4L*(ranked.length+w.length));
        scheduled++;
        if (!silent) pulls++;
        timer((long)period, Tick.PULL);
    }
    private void adjust() {
        int growth = missing.size() - previousMissing;
        if (growth > 0) period = (double)Setup.adjust / (growth + useful);
        else if (!missing.isEmpty() && useless <= useful) period *= 0.9;
        else period *= 1.1;
        period = Math.max(Setup.minPull, Math.min(Setup.maxPull, period));
        previousMissing = missing.size();
        useful = useless = 0;
        timer(Setup.adjust, Tick.ADJUST);
    }
    private void respond(Pull p) {
        int[] w = window();
        if (Setup.learnRequests) learn(p.window);
        int match = -1;
        for (int id : p.ranked) {
            Long received = history.get(id);
            if (received != null && tradable(received)) { match = id; break; }
        }
        send(p.from, new Reply(match, w), 24L + 4L*w.length + (match < 0 ? 0 : Setup.payload));
    }
    private void beginSamples() {
        samplingStart=now();
        while (pending.size() < Setup.target) pending.add(targets.nextInt(Setup.dim * Setup.dim));
        requestSamples(false);
    }
    private boolean holds(int cell, int line) {
        int offset = line < Setup.dim ? cell % Setup.dim : cell / Setup.dim;
        return Setup.lineOf(index) == line &&
                (reconstructed >= 0 || custody.get(offset / (Setup.dim / Setup.parts)));
    }
    private void requestSamples(boolean retry) {
        for (Iterator<Integer> it = pending.iterator(); it.hasNext();) {
            int cell = it.next();
            int row = cell / Setup.dim, column = Setup.dim + cell % Setup.dim;
            if (retry && !silent) observer.timedOut++;
            if (holds(cell, row) || holds(cell, column)) {
                observer.record(index,index,"local_cell",cell,-1,-1,true);
                it.remove();
                continue;
            }
            int line = CommonState.r.nextBoolean() ? row : column;
            int dest = Setup.holder(line);
            if (!silent) observer.asks++;
            send(dest, new Ask(index, cell, line, now()), 32);
        }
        if (pending.isEmpty()) sampled = now();
        else timer(Setup.retry, Tick.SAMPLES);
    }
    public void processEvent(Node node, int protocol, Object event) {
        if (now() > Setup.horizon || Setup.slot>=Setup.slots) return;
        expireMissing();
        int sender=index;
        long sent=-1;
        if(event instanceof Delivery packet) {
            sender=packet.sender;
            sent=packet.sent;
            event=packet.payload;
        }
        if (event == Tick.SHUFFLE) {
            view.start(this);
            timer(Setup.shuffleMs,Tick.SHUFFLE);
        } else if (event instanceof View.Exchange e) view.receive(this,e);
        else if (event instanceof View.Answer a) view.finish(this,a);
        else if (event == Tick.PULL) probe();
        else if (event == Tick.ADJUST) adjust();
        else if (event == Tick.SAMPLES) { if (!pending.isEmpty()) requestSamples(true); }
        else if (event instanceof Seed s) {
            observer.record(index,sender,Setup.das ? "producer_seed" : "origin",s.id,sent,-1,false);
            lastTtl=Setup.estimate ? Setup.budget(view.population(index)) : Setup.ttl;
            push(s.id, lastTtl);
        }
        else if (event instanceof Push p) {
            observer.record(index,sender,"push_data",p.id,sent,-1,false);
            push(p.id, p.hops); learn(p.window);
        }
        else if (event instanceof Pull p) respond(p);
        else if (event instanceof Reply r) {
            if (r.id >= 0) observer.record(index,sender,"pull_data",r.id,sent,-1,false);
            boolean fresh=r.id>=0 && accept(r.id);
            if (fresh) { useful++; pulled++; }
            else {
                useless++;
                if (r.id<0) emptyReplies++; else duplicateReplies++;
            }
            if (fresh || Setup.learnUseless) learn(r.window);
        } else if (event instanceof Ask a) {
            if (holds(a.cell, a.line)) send(a.from, new Cell(a.cell,a.requested), 24L+Setup.cellBytes);
        } else if (event instanceof Cell c) {
            observer.record(index,sender,"sample_reply",c.id,sent,c.requested,true);
            if (pending.remove(c.id) && pending.isEmpty()) sampled = now();
        }
    }
}
