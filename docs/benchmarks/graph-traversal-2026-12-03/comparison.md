# Go vs Zig: disk graph traversal (10K nodes)

| Query | Go median ms | Zig median ms | Go/Zig | Go B/op | Go allocs/op | Go range ms | Zig range ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| one_hop | 80.722 | 146.689 | 0.55x | 25818326 | 549923 | 71.152–86.005 | 49.004–148.614 |
| two_hop | 132.161 | 90.536 | 1.46x | 53078860 | 1169944 | 132.148–139.859 | 60.868–210.319 |
| anchored_one_hop | 0.008 | 0.020 | 0.41x | 4520 | 101 | 0.008–0.009 | 0.017–0.055 |
| anchored_two_hop | 0.014 | 0.003 | 4.12x | 7288 | 164 | 0.012–0.019 | 0.003–0.004 |
| anchored_one_hop_ordered | 0.008 | 0.003 | 2.45x | 4712 | 108 | 0.008–0.011 | 0.002–0.014 |
| anchored_two_hop_ordered | 0.012 | 0.003 | 3.80x | 7480 | 171 | 0.012–0.013 | 0.003–0.004 |

Warm public Cypher queries after close/reopen on a 10K-node chain. Fixture setup and result validation are outside timing. Go samples average the benchmark iterations recorded in the raw output; Zig samples time individual invocations and exclude result deallocation. Runtime allocation/GC and storage implementations differ. Shared-host timing can vary substantially; median ratios alone do not establish superiority. These are query wall times, not CPU utilization, cold-cache latency, or peak RSS.
