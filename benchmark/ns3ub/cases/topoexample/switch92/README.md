# switch92

- 512 个 DEVICE node，node `0..511`，每个 `portNum=8`。
- 每两个 node 组成一个逻辑 device：`(2d, 2d+1)`，共 256 个逻辑 device。
- 64 个 Leaf SWITCH，node `512..575`，每个 128 端口。
- 32 个 Spine SWITCH，node `576..607`，每个 128 端口。
- 设备接入链路 4096 条，Leaf-Spine 链路 4096 条，共 8192 条，均为 `800Gbps`、`30ns`。
- 每个 Leaf 连接 8 个 DEVICE node（4 个逻辑 device）；每个 Leaf 到每个 Spine 有 2 条链路。
