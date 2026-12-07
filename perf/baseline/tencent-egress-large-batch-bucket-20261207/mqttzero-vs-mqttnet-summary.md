# Raw benchmark matrix

| Cell | Broker | Runs | Throughput | Publish p50/p95/p99 µs | Delivery p50/p95/p99 µs | CPU ms/1000 deliveries | CPU % | Peak RSS MB | Peak PSS MB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| qos0-subs100-payload131072 | mqttnet | 3 | 129.39 | 120/3,731/6,458 | 41,711/76,387/85,779 | 73.67 | 95.1 | 129.5 | 106.7 |
| qos0-subs100-payload131072 | mqttzero | 3 | 132.02 | 114/3,454/6,212 | 39,562/80,258/91,473 | 73.30 | 96.5 | 106.3 | 83.6 |

- qos0-subs100-payload131072: throughput 1.020x, CPU/1000 deliveries 0.995x, delivery p99 1.066x, RSS 0.821x, composite score 1.026
