# 06 All-to-All（192switch 拓扑）

沿用 `集合通信/all2all/06_16mb_total` 的流量：512 节点、每个发送端总预算 **16 MiB**，均分给 511 个远端节点，每流 32,832 B。

- 拓扑：`topoexample/192switch`（512 个 DEVICE node，每 node 16 口；128 Leaf + 64 Spine，共 192 台交换机）
- `transport_channel.csv` 按各节点端口数轮询分配 TP 端口（`portId = tpn % portNum`）
