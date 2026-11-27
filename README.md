<h1 align="center">
  <img src="Meta.png" alt="Meta Kennel" width="200">
  <br>Meta Kernel<br>
</h1>

<h3 align="center">Another Mihomo Kernel.</h3>

<p align="center">
  <a href="https://goreportcard.com/report/github.com/MetaCubeX/mihomo">
    <img src="https://goreportcard.com/badge/github.com/MetaCubeX/mihomo?style=flat-square">
  </a>
  <img src="https://img.shields.io/github/go-mod/go-version/MetaCubeX/mihomo/Alpha?style=flat-square">
  <a href="https://github.com/MetaCubeX/mihomo/releases">
    <img src="https://img.shields.io/github/release/MetaCubeX/mihomo/all.svg?style=flat-square">
  </a>
  <a href="https://github.com/MetaCubeX/mihomo">
    <img src="https://img.shields.io/badge/release-Meta-00b4f0?style=flat-square">
  </a>
</p>

## DNS 全量主动预取

本分支跟随官方 Mihomo Alpha，唯一新增的 Core 功能是 DNS 全量主动预取。DNS 服务启用时，预取默认开启。可以通过以下配置关闭预取。

```yaml
dns:
  prefetch-domain: false
```

真实 DNS 响应的剩余缓存有效期降到原 TTL 的 50% 时，后台会向原上游刷新。每个 Resolver 按最早刷新时间设置一个动态定时器，最多并发刷新 64 条。即使没有客户端再次访问，缓存中的条目也会继续刷新，直至自然淘汰或手动清除。后台刷新保留 LRU 和 ARC 的访问顺序及淘汰机制，失败时保留原响应和过期时间，30 秒后可重试。

### 构建与下载

`Custom Alpha` 每天检查官方 Alpha，也支持手动运行和向本仓库 Alpha 推送时运行。同步使用 Git Merge，测试、Race Detector 和所有 Linux amd64／arm64 构建通过后才推送合并结果并发布。遇到冲突或失败时，可在 Actions 日志查阅提交 SHA 和报错。解决冲突后可将合并提交推送到 Alpha。如果当前 Alpha 提交尚未成功发布，下一次定时运行会自动补发，也可从 Alpha 手动重试。

首次使用时，在 GitHub 启用 Actions，将 `Alpha` 设为默认分支，并确保仓库规则允许工作流推送 Alpha 和创建发布标签。工作流使用内置 `GITHUB_TOKEN`。如果 GitHub 拒绝该令牌推送上游工作流文件的变更，可用有工作流权限的账号合并并推送该次更新。

发布标签记录自定义提交，发布说明记录对应的官方 Alpha 提交及构建时间。最新发布提供固定文件名，历史构建也可单独下载。[最新 Alpha](https://github.com/BGzEroll/mihomo/releases/latest) · [历史版本](https://github.com/BGzEroll/mihomo/releases)

- 通用 x86-64 选择 `mihomo-linux-amd64-v1.gz`。支持更高指令集的设备可选择 amd64-v2 或 amd64-v3。
- ARM64 选择 `mihomo-linux-arm64.gz`。
- 从同一发布下载 `checksums.txt`，用 `sha256sum --ignore-missing -c checksums.txt` 校验。解压并赋予执行权限后，可替换现有的 Mihomo 可执行文件。

## Features

- Local HTTP/HTTPS/SOCKS server with authentication support
- VMess, VLESS, Shadowsocks, Trojan, Snell, TUIC, Hysteria protocol support
- Built-in DNS server that aims to minimize DNS pollution attack impact, supports DoH/DoT upstream and fake IP.
- Rules based off domains, GEOIP, IPCIDR or Process to forward packets to different nodes
- Remote groups allow users to implement powerful rules. Supports automatic fallback, load balancing or auto select node
  based off latency
- Remote providers, allowing users to get node lists remotely instead of hard-coding in config
- Netfilter TCP redirecting. Deploy Mihomo on your Internet gateway with `iptables`.
- Comprehensive HTTP RESTful API controller

## Dashboard

A web dashboard with first-class support for this project has been created; it can be checked out at [metacubexd](https://github.com/MetaCubeX/metacubexd).

## Configration example

Configuration example is located at [/docs/config.yaml](https://github.com/MetaCubeX/mihomo/blob/Alpha/docs/config.yaml).

## Docs

Documentation can be found in [mihomo Docs](https://wiki.metacubex.one/).

## For development

Requirements:
[Go 1.20 or newer](https://go.dev/dl/)

Build mihomo:

```shell
git clone https://github.com/MetaCubeX/mihomo.git
cd mihomo && go mod download
go build
```

Set go proxy if a connection to GitHub is not possible:

```shell
go env -w GOPROXY=https://goproxy.io,direct
```

Build with gvisor tun stack:

```shell
go build -tags with_gvisor
```

### IPTABLES configuration

Work on Linux OS which supported `iptables`

```yaml
# Enable the TPROXY listener
tproxy-port: 9898

iptables:
  enable: true # default is false
  inbound-interface: eth0 # detect the inbound interface, default is 'lo'
```

## Debugging

Check [wiki](https://wiki.metacubex.one/api/#debug) to get an instruction on using debug
API.

## Credits

- [Dreamacro/clash](https://github.com/Dreamacro/clash)
- [SagerNet/sing-box](https://github.com/SagerNet/sing-box)
- [riobard/go-shadowsocks2](https://github.com/riobard/go-shadowsocks2)
- [v2ray/v2ray-core](https://github.com/v2ray/v2ray-core)
- [WireGuard/wireguard-go](https://github.com/WireGuard/wireguard-go)
- [yaling888/clash-plus-pro](https://github.com/yaling888/clash)

## License

This software is released under the GPL-3.0 license.

**In addition, any downstream projects not affiliated with `MetaCubeX` shall not contain the word `mihomo` in their names.**