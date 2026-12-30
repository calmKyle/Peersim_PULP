package peersim.pulp;

import java.util.*;
import peersim.core.CommonState;

/** Cyclon peer-sampling service for the paper's single-overlay stream workload. */
final class View {
    record Entry(int node, int age) {}
    record Exchange(int from, List<Entry> sample) {}
    record Answer(List<Entry> sample) {}
    final LinkedHashMap<Integer,Integer> ages = new LinkedHashMap<>();
    final List<Integer> offered = new ArrayList<>();

    // Section 3.2 interval density with simulated peer IDs and circular distances.
    private final Map<Integer,Long> seen=new HashMap<>();
    private void remember(int node) {
        if (Setup.estimate) seen.put(node,CommonState.getTime());
    }
    private static double position(int node) {
        return new SplittableRandom(node).nextDouble();
    }
    double population(int self) {
        long now=CommonState.getTime();
        ages.keySet().forEach(this::remember);
        seen.values().removeIf(t -> now-t>=Setup.densityMs);
        double center=position(self);
        double radius=seen.keySet().stream().mapToDouble(id -> {
            double distance=Math.abs(position(id)-center);
            return Math.min(distance,1-distance);
        }).sorted().skip(Setup.densityK-1).findFirst().orElseThrow();
        return Math.max(seen.size()+1.0,1+(Setup.densityK-1)/(2*radius));
    }
    void bootstrap(int self) {
        while (ages.size() < Setup.viewSize) ages.put(Setup.directoryPeer(self),0);
        ages.keySet().forEach(this::remember);
    }
    int randomPeer() {
        int n = CommonState.r.nextInt(ages.size());
        for (int id : ages.keySet()) if (n-- == 0) return id;
        throw new IllegalStateException("Empty peer view");
    }
    List<Entry> select(int limit, int excluded) {
        List<Integer> ids = new ArrayList<>(ages.keySet());
        ids.remove(Integer.valueOf(excluded));
        Collections.shuffle(ids,CommonState.r);
        List<Entry> sample = new ArrayList<>();
        for (int id : ids.subList(0,Math.min(limit,ids.size()))) sample.add(new Entry(id,ages.get(id)));
        return sample;
    }
    void start(Pulp p) {
        if (!offered.isEmpty()) return;
        ages.replaceAll((id,age) -> age+1);
        int oldest = Collections.max(ages.entrySet(),Map.Entry.comparingByValue()).getKey();
        List<Entry> sample = select(Setup.exchange-1,oldest);
        offered.add(oldest);
        for (Entry e : sample) offered.add(e.node);
        sample.add(new Entry(p.index,0));
        p.send(oldest,new Exchange(p.index,sample),24L+6L*sample.size());
    }
    void receive(Pulp p, Exchange e) {
        List<Entry> sample = select(Setup.exchange,e.from);
        p.send(e.from,new Answer(sample),24L+6L*sample.size());
        merge(p.index,e.sample,sample.stream().map(Entry::node).toList());
    }
    void finish(Pulp p, Answer a) {
        merge(p.index,a.sample,offered);
        offered.clear();
    }
    private void merge(int self,List<Entry> incoming,List<Integer> offeredSlots) {
        Iterator<Integer> slots = offeredSlots.iterator();
        for (Entry e : incoming) {
            if (e.node==self) continue;
            remember(e.node);
            if (ages.containsKey(e.node)) continue;
            while (ages.size() >= Setup.viewSize && slots.hasNext()) ages.remove(slots.next());
            if (ages.size()<Setup.viewSize) ages.put(e.node,e.age);
        }
    }
}
