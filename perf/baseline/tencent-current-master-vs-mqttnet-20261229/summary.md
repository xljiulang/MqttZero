# Raw benchmark matrix

| Cell | Broker | Runs | Throughput | Publish p50/p95/p99 µs | Delivery p50/p95/p99 µs | CPU ms/1000 deliveries | CPU % | Peak RSS MB | Peak PSS MB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| qos0-subs1-payload32 | mqttnet | 3 | 56,969.40 | 14/26/101 | 1,298/4,424/7,735 | 15.28 | 87.0 | 69.6 | 49.2 |
| qos0-subs1-payload32 | mqttzero | 3 | 64,517.90 | 12/22/66 | 1,385/4,536/8,584 | 13.97 | 89.9 | 87.9 | 64.8 |
| qos0-subs1-payload65536 | mqttnet | 3 | 10,256.01 | 14/105/2,710 | 32,168/93,698/120,623 | 106.67 | 111.8 | 326.6 | 299.5 |
| qos0-subs1-payload65536 | mqttzero | 3 | 12,573.56 | 13/103/2,084 | 12,675/24,601/32,706 | 85.51 | 107.5 | 116.4 | 93.2 |
| qos0-subs1-payload8192 | mqttnet | 3 | 27,302.66 | 25/56/293 | 11,099/36,097/43,009 | 34.02 | 93.5 | 102.6 | 79.1 |
| qos0-subs1-payload8192 | mqttzero | 3 | 29,761.05 | 26/49/230 | 1,676/15,100/27,251 | 29.22 | 90.1 | 115.6 | 85.8 |
| qos0-subs100-payload32 | mqttnet | 3 | 2,039.15 | 17/281/1,603 | 4,078/8,594/11,772 | 4.57 | 92.8 | 74.0 | 53.6 |
| qos0-subs100-payload32 | mqttzero | 3 | 2,390.40 | 18/310/1,495 | 3,533/6,547/8,699 | 3.98 | 95.5 | 76.0 | 52.7 |
| qos0-subs100-payload65536 | mqttnet | 3 | 199.67 | 94/1,754/3,862 | 51,796/100,625/118,677 | 51.91 | 103.3 | 104.9 | 81.6 |
| qos0-subs100-payload65536 | mqttzero | 3 | 245.28 | 89/2,208/4,952 | 41,339/79,378/98,119 | 40.58 | 99.3 | 183.3 | 159.8 |
| qos0-subs100-payload8192 | mqttnet | 3 | 978.19 | 37/737/2,528 | 9,307/18,817/24,966 | 10.29 | 100.4 | 118.6 | 94.2 |
| qos0-subs100-payload8192 | mqttzero | 3 | 1,144.09 | 38/743/2,286 | 8,025/15,622/20,435 | 8.70 | 99.4 | 109.9 | 86.0 |
| qos1-subs1-payload32 | mqttnet | 3 | 12,870.56 | 69/119/175 | 70/117/173 | 71.83 | 91.2 | 69.9 | 49.2 |
| qos1-subs1-payload32 | mqttzero | 3 | 11,342.51 | 79/133/190 | 79/129/187 | 85.05 | 96.4 | 72.1 | 50.2 |
| qos1-subs1-payload65536 | mqttnet | 3 | 4,723.22 | 190/310/703 | 225/373/752 | 199.88 | 95.0 | 78.3 | 56.1 |
| qos1-subs1-payload65536 | mqttzero | 3 | 4,956.88 | 187/286/443 | 226/324/544 | 189.78 | 94.6 | 73.9 | 51.1 |
| qos1-subs1-payload8192 | mqttnet | 3 | 8,357.09 | 106/170/464 | 110/179/478 | 113.98 | 94.8 | 70.5 | 49.3 |
| qos1-subs1-payload8192 | mqttzero | 3 | 8,118.02 | 112/173/249 | 118/183/272 | 120.65 | 97.9 | 72.4 | 50.2 |
| qos1-subs100-payload32 | mqttnet | 3 | 417.25 | 2,203/4,689/6,194 | 1,822/4,458/6,265 | 22.53 | 93.9 | 73.7 | 50.8 |
| qos1-subs100-payload32 | mqttzero | 3 | 427.89 | 2,160/4,348/6,015 | 1,774/4,329/6,189 | 22.64 | 96.8 | 76.0 | 53.0 |
| qos1-subs100-payload65536 | mqttnet | 3 | 147.40 | 6,311/13,082/17,669 | 7,899/18,905/28,545 | 60.64 | 89.3 | 94.7 | 72.3 |
| qos1-subs100-payload65536 | mqttzero | 3 | 138.24 | 6,849/14,304/18,561 | 8,431/17,033/24,103 | 67.20 | 93.6 | 103.5 | 81.1 |
| qos1-subs100-payload8192 | mqttnet | 3 | 362.87 | 2,538/5,175/7,160 | 2,141/5,220/7,508 | 25.26 | 91.2 | 115.7 | 88.3 |
| qos1-subs100-payload8192 | mqttzero | 3 | 348.30 | 2,652/5,392/7,183 | 2,354/5,552/7,820 | 27.62 | 96.1 | 79.4 | 56.8 |
| qos2-subs1-payload32 | mqttnet | 3 | 6,420.06 | 141/231/380 | 76/124/186 | 139.55 | 90.1 | 69.8 | 49.4 |
| qos2-subs1-payload32 | mqttzero | 3 | 5,605.11 | 164/256/436 | 87/137/203 | 174.28 | 97.6 | 72.8 | 50.2 |
| qos2-subs1-payload65536 | mqttnet | 3 | 3,164.03 | 280/506/903 | 223/370/764 | 295.37 | 92.7 | 75.7 | 53.4 |
| qos2-subs1-payload65536 | mqttzero | 3 | 3,393.08 | 274/423/679 | 224/316/474 | 280.31 | 94.2 | 74.5 | 51.8 |
| qos2-subs1-payload8192 | mqttnet | 3 | 4,860.28 | 185/295/632 | 117/180/508 | 191.02 | 92.8 | 70.6 | 49.3 |
| qos2-subs1-payload8192 | mqttzero | 3 | 4,627.52 | 199/303/515 | 128/185/268 | 206.45 | 95.4 | 73.4 | 50.3 |
| qos2-subs100-payload32 | mqttnet | 3 | 208.54 | 4,522/7,421/9,803 | 1,785/4,096/5,927 | 44.13 | 92.4 | 73.5 | 50.6 |
| qos2-subs100-payload32 | mqttzero | 3 | 204.64 | 4,629/7,444/10,364 | 1,838/4,067/5,869 | 47.04 | 96.1 | 86.6 | 63.5 |
| qos2-subs100-payload65536 | mqttnet | 3 | 105.58 | 8,984/13,928/19,044 | 5,203/10,270/14,466 | 86.35 | 91.1 | 93.4 | 71.1 |
| qos2-subs100-payload65536 | mqttzero | 3 | 99.48 | 9,581/15,011/20,135 | 5,613/11,032/15,176 | 97.24 | 95.9 | 92.3 | 69.7 |
| qos2-subs100-payload8192 | mqttnet | 3 | 199.08 | 4,784/7,389/10,283 | 2,029/4,340/6,185 | 45.89 | 90.8 | 118.9 | 91.3 |
| qos2-subs100-payload8192 | mqttzero | 3 | 182.04 | 5,210/8,378/11,296 | 2,285/4,837/6,863 | 53.20 | 96.9 | 79.2 | 56.7 |

- qos0-subs1-payload32: throughput 1.133x, CPU/1000 deliveries 0.915x, delivery p99 1.110x, RSS 1.263x, composite score 1.015
- qos0-subs1-payload65536: throughput 1.226x, CPU/1000 deliveries 0.802x, delivery p99 0.271x, RSS 0.356x, composite score 1.739
- qos0-subs1-payload8192: throughput 1.090x, CPU/1000 deliveries 0.859x, delivery p99 0.634x, RSS 1.127x, composite score 1.161
- qos0-subs100-payload32: throughput 1.172x, CPU/1000 deliveries 0.870x, delivery p99 0.739x, RSS 1.028x, composite score 1.166
- qos0-subs100-payload65536: throughput 1.228x, CPU/1000 deliveries 0.782x, delivery p99 0.827x, RSS 1.748x, composite score 1.105
- qos0-subs100-payload8192: throughput 1.170x, CPU/1000 deliveries 0.845x, delivery p99 0.819x, RSS 0.926x, composite score 1.170
- qos1-subs1-payload32: throughput 0.881x, CPU/1000 deliveries 1.184x, delivery p99 1.081x, RSS 1.032x, composite score 0.891
- qos1-subs1-payload65536: throughput 1.049x, CPU/1000 deliveries 0.949x, delivery p99 0.723x, RSS 0.945x, composite score 1.112
- qos1-subs1-payload8192: throughput 0.971x, CPU/1000 deliveries 1.058x, delivery p99 0.569x, RSS 1.027x, composite score 1.085
- qos1-subs100-payload32: throughput 1.026x, CPU/1000 deliveries 1.005x, delivery p99 0.988x, RSS 1.032x, composite score 1.005
- qos1-subs100-payload65536: throughput 0.938x, CPU/1000 deliveries 1.108x, delivery p99 0.844x, RSS 1.093x, composite score 0.968
- qos1-subs100-payload8192: throughput 0.960x, CPU/1000 deliveries 1.093x, delivery p99 1.042x, RSS 0.686x, composite score 1.007
- qos2-subs1-payload32: throughput 0.873x, CPU/1000 deliveries 1.249x, delivery p99 1.091x, RSS 1.044x, composite score 0.871
- qos2-subs1-payload65536: throughput 1.072x, CPU/1000 deliveries 0.949x, delivery p99 0.620x, RSS 0.984x, composite score 1.148
- qos2-subs1-payload8192: throughput 0.952x, CPU/1000 deliveries 1.081x, delivery p99 0.528x, RSS 1.039x, composite score 1.085
- qos2-subs100-payload32: throughput 0.981x, CPU/1000 deliveries 1.066x, delivery p99 0.990x, RSS 1.178x, composite score 0.953
- qos2-subs100-payload65536: throughput 0.942x, CPU/1000 deliveries 1.126x, delivery p99 1.049x, RSS 0.988x, composite score 0.938
- qos2-subs100-payload8192: throughput 0.914x, CPU/1000 deliveries 1.159x, delivery p99 1.110x, RSS 0.666x, composite score 0.965
