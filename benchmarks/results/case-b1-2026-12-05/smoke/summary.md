# B1 experiment

Status: B1_REPRODUCED

Server drop delta scope: server process.

| Job | Run | Case | Receiver | Fast | Slow | Receiver only (slow) | Server drop delta |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| capmesh-b1-smoke-control-1 | d734955c | CONTROL_PASS | 30000 | 30000 | 30000 | 0 | 0.0 |
| capmesh-b1-smoke-fault-1 | d176a0f0 | REPRODUCED | 30000 | 30000 | 12324 | 17676 | 17676.0 |
