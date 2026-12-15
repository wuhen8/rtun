# rtun

基于 Rust + Tokio 的高性能内网穿透工具：把内网服务映射到公网端口，支持 TCP / UDP 转发，以及 P2P NAT 打洞直连（打洞失败可自动回落到服务器中继）。

## 组成

| 二进制 | 作用 |
| --- | --- |
| `rtun-server` | 部署在公网服务器，提供控制通道、数据中继与 STUN 辅助 |
| `rtun-client` | 部署在内网侧，把服务端端口映射到本地服务 |

## 快速开始

```bash
# 服务端（公网）
./rtun-server -c server.yaml

# 客户端（内网）
./rtun-client -c client.yaml
```

`server.yaml` 与 `client.yaml` 中的 `token` 必须一致；客户端 `proxies` 支持端口区间（`8000-8005`）、离散端口（`8000,8080`）以及 `tcp` / `udp` / `both` 协议；`p2p_services` 与 `p2p_visitors` 用于点对点直连。

命令行参数也可直接覆盖配置，例如：

```bash
./rtun-client -s 1.2.3.4:7000 -t <token> -r 8000-8005 -l 9000-9005 -p both
./rtun-client --p2p-visitor p2p-ssh --p2p-bind-port 18022 --p2p-password <key>
```

```bash
./rtun-server --help
./rtun-client --help
```

## 预编译版本

每个 Release 提供 7 个平台的 `rtun-server` / `rtun-client`：

`linux-amd64`、`linux-arm64`、`linux-armv7l`、`linux-armv5l`、`darwin-arm64`、`windows-amd64`、`windows-arm64`（Linux 各架构为静态 musl 链接，可直接丢到路由器 / 精简系统运行）。

## 本地构建

```bash
./build.sh            # 全部平台
./build.sh amd64      # 单个平台：amd64 / armv5l / armv7l / arm64 / macos / windows / windows-arm64
```

产物统一输出到 `release/`。`arm64` / `macos` / `windows-arm64` 依赖 [cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild) 与 `zig`。

## CI

`.github/workflows/build.yml`：

- `push` 到 `main`、任意 `pull_request`、手动 `workflow_dispatch`：矩阵构建 7 个平台并上传 Artifacts
- 推送 `v*` 标签：构建通过后自动创建 GitHub Release，附全部二进制、配置模板与 `SHA256SUMS.txt`

```bash
git tag v0.1.0 && git push origin v0.1.0
```