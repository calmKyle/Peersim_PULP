# PULP on PeerSim

This separate project builds against the PeerSim Java sources from the supplied archive. Use JDK 21 and GNU Make on Linux. The JEP configuration-parser dependency is included. Each run writes a node summary, a compressed event history and a compressed per-data summary beside OUTPUT. The results directory contains the reference runs with seed 19999.

```sh
cd PULP_Observer
make run                                      # small two-phase DAS workload
make run CONFIG=config/paper.cfg              # multi-source dissemination
make run CONFIG=config/das.cfg                # one full DAS slot, 16384 validators
make run CONFIG=config/das.cfg OVERRIDES='OMISSION=0 OUTPUT=honest.csv'
make run CONFIG=config/das.cfg OVERRIDES='PEER_BPS=20000000 PRODUCER_BPS=10000000000 OUTPUT=comment-rates.csv'
```

## Observer output

Keep the supplied final report schedule (HORIZON+1) for this single-slot model. Timestamps use simulated milliseconds from proposal zero. OUTPUT names the node CSV. For OUTPUT=das-nodes.csv, the companion filenames are das-nodes-arrivals.csv.gz and das-nodes-per-data.csv.gz. Each run replaces files with those names. Override OUTPUT when comparing runs.

| Output | Unit of observation | What to read |
|---|---|---|
| Node summary | One row per validator, including validators with zero arrivals | Original PULP columns followed by GossipSub-style headings. Time lists use semicolons and empty lists use []. |
| Arrivals | One row per observed payload or local acquisition, in PeerSim delivery order | Filter by node, item_type and item_id. Use event to distinguish producer_seed, push_data, pull_data, sample_reply, local_cell and paper-stream origin. Same-time events remain separate rows. Metadata advertisements and empty replies carry no payload. |
| Per-data summary | One row per receiving node, item type and observed ID | first_ms, last_ms, occurrences and duplicates. Sum duplicates across nodes for the network total for an ID. |

Shard IDs identify (axis, line, part). Cell IDs identify (row, column). The trace includes decoded coordinates. A repeated copy of the same shard at the same node increments its duplicate count across producer, push and pull paths. A sample reply for an already satisfied cell counts as a duplicate cell. A local hit appears with event local_cell, so it can be excluded from network-arrival analyses. A paper-stream origin is a local publication. Local events have empty wire timing fields.

**Mapping to GossipSub plots**

- Seed Arrival Times lists every direct producer seed received by that node, including other custody lines and repeated deliveries. Seed Part Arrival Times lists the first arrival of each distinct part of the assigned custody line, through any path, including parts received after reconstruction. reconstructed_ms is the threshold-crossing time.
- Seed RTT Times and Seed Part RTT Times retain the plotting labels and measure one-way delay from sender enqueue through upload and propagation. PULP has no seed acknowledgement. Sample RTT Times measures the actual elapsed time from enqueue of the specific successful request to arrival of its reply. Late responses preserve their original request timestamp in the trace.
- Sample Arrival Times and Total Sample Received count first successful remote replies. Sample Available Times includes both first remote replies and local hits. Its 73rd entry marks completion in the default DAS profiles. Duplicate Sample Replies counts late remote replies to already satisfied targets. The arrivals trace retains every such reply.
- Total Sample Req Sent counts transmitted requests. Total Sample Req Timedout counts previously sent requests whose cell remains pending at the next retry tick. Silent nodes send no requests. At the horizon, a still-outstanding request may be awaiting its retry tick.
- Duplicated_Data counts repeated dissemination payloads. Shards_Amount counts distinct dissemination payloads including relayed items. In the paper profile these are stream messages. Duplicated_IHAVE is empty because PULP uses piggybacked trading windows. Avg Bandwidth is offered outbound kbit/s across the observation horizon (bytes enqueued × 8 / elapsed ms). This differs from a utilization or serialization-only rate.
- Min/Avg/Max use the indicated list. Empty series have blank statistics. A blank Custody 2 reflects the single-line assignment.

Pandas reads the compressed files directly:

```python
import pandas as pd

events = pd.read_csv("smoke-nodes-arrivals.csv.gz")
copies = pd.read_csv("smoke-nodes-per-data.csv.gz")
print(events.query("node == 1 and item_type == 'shard' and item_id == 8"))
print(copies.query("node == 1 and item_type == 'shard' and item_id == 8"))
```

For that example (seed 19999), node 1 records shard 8 at 1037 and 1053 ms, giving one duplicate. See examples/ for complete smoke and paper-profile outputs and examples/full/ for the 16384-validator DAS run. The earlier reference results in results/ use the original shorter summary format.

## PULP dissemination

Pulp.java implements Section 3.4 and Algorithm 1 of Felber, Kermarrec, Leonini, Rivière and Voulgaris, “Pulp: An adaptive gossip-based dissemination protocol for multi-source message streams,” DOI 10.1007/s12083-011-0110-x. The application receives a message once. First push deliveries forward to distinct random peers until the hop budget expires. Pulled deliveries enter history without restarting the push wave. Push, pull and reply packets carry the sender’s trading window. A periodic probe carries the shuffled missing set, even when it is empty. Its recipient returns the first requested ID in its own trading window, or an empty reply. Duplicate and empty replies count as useless for the local pull controller. Missing-set growth sets the period to the adjustment interval divided by the sum of backlog growth and useful replies. Otherwise Algorithm 1 adjusts the period by a factor of 0.9 or 1.1 and bounds it. The next probe samples the current period when it schedules its successor.

The paper profile uses 300 nodes, fanout 2, TTL 3, a 200–30000 ms pull range and a 25-entry Cyclon view exchanging five entries every 5000 ms. Views start populated to model a joined overlay. A fixed known population supplies the experiment's TTL and fanout. The interval-density population estimator, node churn and deployment-specific PlanetLab traces are outside this experiment. Message arrivals, link parameters, history retention and trading-window age margins are configurable experiment choices. Run-wide delivered identifiers support exact coverage for these finite workloads.

## PULP with the PANDAS-inspired DAS workload

The full configuration uses one producer, 256 topic overlays of 64 validators, an already-extended 512 × 512 matrix, 512 bytes per cell and eight non-overlapping parts per line. Each topic has two rows and two columns with 16 custodians per line. Producer seeding sends two copies of each part to distinct topic members. The builder orders sends by part, position and axis. PULP independently disseminates each seeded part within its topic. The full topic directory supplies random peers as requested. Samples use a global deterministic custody directory. The DAS-specific pull periods are shorter than the paper experiment's periods.

Each validator starts its 73 distinct uniform cell targets when it first accepts a matching custody part. Every retry keeps the same cell, selects a row or column and chooses a random custodian. A custodian can serve a cell from an individual part or from a line reconstructed after half its distinct parts have arrived. A local hit also satisfies the cell. Multiple replies for one target count once. Empty requests receive no application reply and retry at the next interval. The model assumes valid encoded data, instantaneous local reconstruction and verification, and charges a full cell on a remote success. It represents the availability of bytes without generating Reed–Solomon symbols or KZG proofs. This is a single-slot latency experiment. There is no overlapping-slot traffic or attestation protocol.

Network rates are in bits per second. Each node has one FIFO uplink and independent uniform one-way propagation delay. Serialization accumulates at fractional milliseconds, then delivery uses the integer millisecond clock (sub-millisecond fractions truncate). Waiting on propagation does not occupy the uplink. Wire sizes use a modeled 24-byte envelope, 4-byte message identifiers, 6-byte Cyclon entries, and a 32-byte DAS request. Receiver bandwidth, packet loss and transport retransmissions are outside this model. The omission setting independently samples validators that receive messages but suppress outgoing transmissions.

## Reading the results

Each DAS row records its first matching part, reconstruction time and time all distinct targets became available, measured from the proposal at zero. A time of -1 means the event was unobserved by the horizon. The deadline is inclusive at 4000 ms. Missing and silent validators remain in the overall denominator. The silent column permits separate honest-validator calculations. For the paper stream profile use unique_items and new_items_by_pull. DAS time fields have no interpretation for that profile.

See AUDIT.md for the original GossipSub behavior and the counts from both implementations. Run make clean to remove compiled classes. The bundled PeerSim files preserve their source notices. JEP 2.4.2 is distributed as org.scijava:jep:2.4.2 (GPL v3). Its SHA-256 is 8c0fc6ec8645cb2bf9351cf76be17674dadf57579cd20da31df145bbbe63457c.
