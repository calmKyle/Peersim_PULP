# GossipSub audit and validation

The supplied Java sources compiled with JDK 21 and JEP 2.4.2. The original GossipConfig.cfg ran to the end of the first 12000 ms slot with random.seed 19999 and the configured 0.4 omission probability. The network had 16500 nodes and the observer exported 16384 validator rows. The supplied observer runs at 12000 ms, skips time zero and includes event-time lists. The counts below use those individual timestamps relative to proposal zero. The row identifiers in the original results CSV are observer loop indices.

| First-slot event | By 4000 ms | By 12000 ms |
|---|---:|---:|
| Fourth custody part in original GossipSub | 16280 | 16286 |
| 73rd response in original GossipSub | 87 | 7683 |

A 128-validator sanity run with an 8 × 8 matrix, four topics and omission disabled produced 73 replies for all 128 validators before 4000 ms. An 8 × 8 matrix contains only 64 distinct cells. This demonstrates the effect of the response-counting metric independently of a run on the 512 × 512 matrix.

## Source-level findings in the uploaded version

| Original file and method | What happens and why it matters |
|---|---|
| CustomDistribution.assignCustodyWithChunks and GossipSubProtocol.shardingBasedDistribution | The configured 64 topic members divide into four primary custody groups of 16. The producer seeds eight disjoint ranges of 64 cells per line, with two sends per range. Recipients are chosen across the whole topic. Some recipients therefore relay parts outside their own primary custody. |
| TopicBasedMesh.createTopicMesh and connectPeersAsymmetric | Each node initially selects eight outgoing neighbors in the topic. The topic member directory gives discovery knowledge. Directed reachability also depends on incoming edges. Forward and reverse traversals of the first 131072 edge records in mesh_connections.csv found strong connectivity in 252 of 256 topics. Topics 131, 181, 209 and 252 failed. This snapshot includes omission nodes, before considering their forwarding behavior. Later heartbeats can change reachability. |
| HeartbeatManager.runHeartbeat and GossipSubProtocol.advertiseMessageIHAVE | The heartbeat runs degree maintenance and retransmits cached advertisements. The candidate lookup is keyed by the original message topic. Eager data travels to its mesh, lazy advertisements go to other members of the same topic with a mesh fallback. Cross-topic sample requests use the global holder directory. A genuine cross-topic advertisement policy would need explicit recipient selection and handlers capable of serving those requests. |
| GossipSubProtocol.processCustody and createWholeRowOrColumnSeed | The configured integer threshold is four. Message equality includes ID, axis, line and part, and the configured copies share a shard ID. At four arrivals the node reads the complete line from the shared static Block. Block.initialiseDataMatrix fills synthetic bytes. Interpret this as an ideal erasure-code availability threshold with zero decoding cost. |
| GossipSubProtocol.samplingStarter | Strategy 2 waits for the block-reset flag and a complete custody line. In PANDAS, Sections 2.a and 2.b describe random cell sampling starting on receipt of seeds while consolidation continues. Waiting for reconstruction is a valid alternative experiment and adds a local dependency to the deadline. |
| GossipSubProtocol.sampleDataRequest, handleSampleRequest and handleSampleResponse | The random choice identifies an axis and line. That same line index is encoded in the request body and applied to data[0][idx]. With Block.ELEMENT_SIZE = 512 this reads one byte of the first cell of the selected line. The response serializes its decimal string. Repeated lines and multiple independently identified requests can increment the counter. To measure DAS, carry (block,row,column), preserve the target on retry, return or charge the full cell, and count a target only once. Include acquired partial cells if the experiment allows early serving. |
| GossipSubProtocol.handleTimeOut | Adaptive parallelism is read in sampleDataRequest. A timeout chooses one replacement destination and creates a fresh request ID. There is no per-cell increase in retry fanout on that path. |
| GossipSubProtocol.publishMessage | Delivery includes queuing delay, but the new queue entry stores now + serialization rather than max(now, previous upload finish) + serialization. Several sends at the same time can use overlapping transmission intervals. Use one monotonically increasing upload-finish time per sender. This is material to the reported producer latency. |
| GossipConfig.cfg and publishMessage | The division by eight interprets 3750000 and 1250000000 as bits/s, giving 3.75 Mbit/s and 1.25 Gbit/s. The comments state 20 Mbit/s and 10 Gbit/s. Record the intended rates explicitly before comparing protocols. |
| TrafficGenerator.execute, processEvent and resetNodeStateForNewBlock | The producer broadcasts asynchronous resets and starts sending seeds immediately. Custody storage and sample callbacks are not keyed by a full block identifier. Late previous-slot messages or an out-of-order reset can interfere with later slots. The deadline findings above use only the first block. |

For a controlled protocol comparison, use one common producer ordering and recipient assignment, the same omission trace, a single cell sampler, matching bandwidth accounting and the same start gate. Change only dissemination. The archive preserves separately measured implementations and their output, so a speedup between these columns would be misleading.

## Results of the separate PULP implementation

The 300-node paper-profile run delivered all 20 messages to every node by 180000 ms. Of the 6000 unique deliveries, 5708 first arrived through pull replies. The other deliveries include origins and pushes. The reduced DAS run completed 73 distinct cells at all 128 validators before 4000 ms.

| DAS profile | Validators | Reconstructed by 4000 ms | Reconstructed by 12000 ms | 73 cells by 4000 ms | 73 cells by 12000 ms | Earliest completion (ms) |
|---|---:|---:|---:|---:|---:|---:|
| smoke | 128 | 128 | 128 | 128 | 128 | 763 |
| das | 16384 | 161 | 9651 | 0 | 8368 | 8158 |
| das-honest | 16384 | 3309 | 16384 | 0 | 16384 | 5195 |
| das-comment-rates | 16384 | 3104 | 9813 | 0 | 9699 | 5681 |

The two full omission-enabled runs have 6500 silent validators out of 16384. The literal-rate producer queues 537264128 bytes, including the modeled envelopes. At 1250000000 bits/s serialization takes 3438.4904192 ms before the last packet begins its propagation delay. Each validator has its own outgoing queue for shard transfers, advertisements, sample requests and replies. The CSVs expose the first eligible seed, reconstruction and sample-completion milestones independently. All results use one simulation seed.
