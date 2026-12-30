# Raw benchmark matrix

| Cell | Broker | Runs | Throughput | Publish p50/p95/p99 µs | Delivery p50/p95/p99 µs | CPU ms/1000 deliveries | CPU % | Peak RSS MB | Peak PSS MB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| qos2-subs1-payload32 | mqttnet | 3 | 6,313.14 | 144/233/391 | 75/127/187 | 144.58 | 91.2 | 69.9 | 49.3 |
| qos2-subs1-payload32 | mqttzero | 3 | 5,431.50 | 168/263/454 | 90/143/214 | 176.37 | 96.3 | 103.9 | 81.5 |
| qos2-subs1-payload65536 | mqttnet | 3 | 3,197.41 | 278/487/880 | 221/355/742 | 291.73 | 93.2 | 76.0 | 53.7 |
| qos2-subs1-payload65536 | mqttzero | 3 | 3,377.16 | 274/424/705 | 223/311/496 | 283.05 | 95.7 | 105.5 | 83.1 |
| qos2-subs1-payload8192 | mqttnet | 3 | 4,816.97 | 188/294/629 | 117/179/492 | 194.03 | 93.2 | 70.5 | 49.2 |
| qos2-subs1-payload8192 | mqttzero | 3 | 4,476.94 | 205/313/543 | 133/195/286 | 215.96 | 96.4 | 105.2 | 82.5 |
| qos2-subs100-payload32 | mqttnet | 3 | 169.90 | 5,677/8,542/10,743 | 2,301/4,867/6,530 | 54.45 | 92.4 | 74.4 | 51.7 |
| qos2-subs100-payload32 | mqttzero | 3 | 206.85 | 4,568/7,369/9,964 | 1,904/4,150/5,841 | 46.24 | 96.7 | 119.0 | 96.6 |
| qos2-subs100-payload65536 | mqttnet | 3 | 107.15 | 8,847/13,918/18,314 | 5,207/10,553/14,460 | 83.17 | 89.2 | 93.7 | 70.7 |
| qos2-subs100-payload65536 | mqttzero | 3 | 98.49 | 9,726/15,425/20,273 | 5,731/11,229/15,361 | 97.29 | 95.7 | 110.2 | 87.7 |
| qos2-subs100-payload8192 | mqttnet | 3 | 201.13 | 4,721/7,235/10,236 | 1,982/4,224/6,229 | 44.59 | 89.6 | 121.1 | 93.1 |
| qos2-subs100-payload8192 | mqttzero | 3 | 184.78 | 5,090/8,106/11,300 | 2,298/4,882/6,815 | 52.57 | 97.0 | 99.1 | 76.5 |

- qos2-subs1-payload32: throughput 0.860x, CPU/1000 deliveries 1.220x, delivery p99 1.144x, RSS 1.487x, composite score 0.820
- qos2-subs1-payload65536: throughput 1.056x, CPU/1000 deliveries 0.970x, delivery p99 0.668x, RSS 1.387x, composite score 1.061
- qos2-subs1-payload8192: throughput 0.929x, CPU/1000 deliveries 1.113x, delivery p99 0.581x, RSS 1.493x, composite score 0.991
- qos2-subs100-payload32: throughput 1.218x, CPU/1000 deliveries 0.849x, delivery p99 0.894x, RSS 1.600x, composite score 1.072
- qos2-subs100-payload65536: throughput 0.919x, CPU/1000 deliveries 1.170x, delivery p99 1.062x, RSS 1.177x, composite score 0.893
- qos2-subs100-payload8192: throughput 0.919x, CPU/1000 deliveries 1.179x, delivery p99 1.094x, RSS 0.819x, composite score 0.935

## Raw client QoS1 acknowledgement timing

| Cell | Broker | Samples | Write p50 µs | Ack p50/p95/p99 µs | Resume p50/p95/p99 µs |
|---|---|---:|---:|---:|---:|
| qos2-subs1-payload32 | mqttnet | 126,266 | 20 | 0/0/0 | 0/0/0 |
| qos2-subs1-payload32 | mqttzero | 108,634 | 20 | 0/0/0 | 0/0/0 |
| qos2-subs1-payload65536 | mqttnet | 63,952 | 74 | 0/0/0 | 0/0/0 |
| qos2-subs1-payload65536 | mqttzero | 67,546 | 69 | 0/0/0 | 0/0/0 |
| qos2-subs1-payload8192 | mqttnet | 96,341 | 46 | 0/0/0 | 0/0/0 |
| qos2-subs1-payload8192 | mqttzero | 89,545 | 44 | 0/0/0 | 0/0/0 |
| qos2-subs100-payload32 | mqttnet | 3,399 | 21 | 0/0/0 | 0/0/0 |
| qos2-subs100-payload32 | mqttzero | 4,138 | 17 | 0/0/0 | 0/0/0 |
| qos2-subs100-payload65536 | mqttnet | 2,144 | 64 | 0/0/0 | 0/0/0 |
| qos2-subs100-payload65536 | mqttzero | 1,971 | 64 | 0/0/0 | 0/0/0 |
| qos2-subs100-payload8192 | mqttnet | 4,024 | 33 | 0/0/0 | 0/0/0 |
| qos2-subs100-payload8192 | mqttzero | 3,697 | 33 | 0/0/0 | 0/0/0 |
