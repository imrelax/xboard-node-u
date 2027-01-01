# Xray 26.12.31 配置迁移与回退

**xboard-node-u v2.5.5** 内置 Xray-core 26.12.31，sing-box 保持 1.14.11。使用默认 Xray 配置时无需增加字段。v2.5.2、v2.5.3 可按[通用升级指南](UPGRADE-v2.5.2.md)直接升级，更早版本先过渡到 v2.5.2。

从 Xray 26.11.9 升级时，优先检查曾被旧版忽略的设置。测试过 Xray 26.12.22 的部署也请核对 `userLevel`、`sudoku` 和 XDrive。

| 正在使用 | 建议先看 |
| --- | --- |
| 自定义路由或阻断响应 | [用户等级与出口](#自定义路由中的-userlevel) · [回复行为和出站确认](#需要人工确认) |
| 代理上游 | [地址和端口](#核对上游地址和端口) · [DNS 动态端口](#dns-动态端口) · [旧格式转换](#节点自动转换) |
| 传输掩码或存储出站 | [旧掩码迁移](#旧传输掩码-sudoku) · [XDrive](#xdrive-存储配置) |
| Shadowsocks 或 Trojan 出站的旧式 Mux | [对端兼容与处理方法](#shadowsocks-和-trojan-出站复用) |

`xray_schema` 仅在需要明确启用新行为的对象上填写。**路由规则用 `"26.12.31"`，出站用 `"26.12"`。** 只希望沿用原行为时，按下文移除旧版忽略的字段，不要批量添加标记。

## 哪些配置需要处理

先核对面板下发的实际配置和本地配置。节点只在内存中处理兼容字段，不会回写原文件或面板。后面的示例是单条规则或出站片段，使用时请替换示例地址和凭据。

### 自定义路由中的 `userLevel`

26.12.22 及更早版本忽略这个字段，26.12.31 会据此选择出口。检查面板 `custom_routes`、主配置 `kernel.custom_route` 和外部 `kernel.custom_config` 文件内的 `routing.rules`。

- **保留原出口**时，删除旧规则里此前被忽略的 `userLevel`，保留其他匹配条件和原出口。省略或填 `null` 无需确认。
- **启用等级匹配**时，在同一条规则里添加 `"xray_schema":"26.12.31"`。该声明只对这一条路由生效。旧的出站声明 `"26.12"` 保持不变，两者不能互相代替。
- 显式填写 `userLevel` 但未确认时，节点拒绝应用并报告来源和字段。正在工作的内核继续使用原配置。`-check-config` 只核验本地可见内容，面板规则还要在节点接收后核验。

```json
{"type":"field","domain":["example.org"],"userLevel":1,"outboundTag":"direct","xray_schema":"26.12.31"}
```

**这个示例会跳过当前等级为 0 的托管用户。** `userLevel` 使用 Xray 的用户等级，与面板用户 ID 和套餐等级无关。可用值为 0 到 65535，列表或范围写成字符串，例如 `"1-3,5"`。含 `0` 的范围在本版 Xray 中等同于通配。启用前要确认规则未命中时的下一条路由和最终出口。

### 旧传输掩码 `sudoku`

检查面板的自定义出站、主配置的 `kernel.custom_outbound` 和外部文件的 `outbounds`。在 `streamSettings.finalmask.tcp` 和 `udp` 中查找 `type` 为 `sudoku` 的条目。XHTTP 分离上下行时还要检查 `downloadSettings`，包括独立运行节点的 `standalone.node.network_settings.extra.downloadSettings`。

26.12.31 已移除 `sudoku`。节点会指出具体字段并拒绝对应配置。请先在通信两端核实可用的传输方案。选择 `tsudoku` 时，按新格式同时配置两端并验证收发，不能只改名称，也不要单方面移除掩码。对端尚未就绪时，暂缓升级该节点。

### 可以原样使用

默认 `block` 仍然立即阻断且不回复，节点自动生成的配置不会触发 `blackhole` 弃用提示。用户显式配置的 `blackhole` 保留原生响应和弃用提示。旧的 `finalRules` 未填 `reply` 或填 `null` 时可以继续使用。

```json
{"tag":"local","protocol":"freedom","settings":{"finalRules":[{"action":"allow","ip":["127.0.0.1/32"]}]}}
```

### 核对上游地址和端口

使用 VLESS、VMess、Trojan、Shadowsocks、HTTP 或 SOCKS 自定义出站时，固定端口和备用端口都要与 `address` 填在**同一个目标**上。

| 出站写法 | 地址 | 端口 |
| --- | --- | --- |
| 扁平格式 | `settings.address` | `settings.port` |
| 旧 VLESS、VMess | `settings.vnext[0].address` | `settings.vnext[0].port` |
| 旧 Trojan、Shadowsocks、HTTP、SOCKS | `settings.servers[0].address` | `settings.servers[0].port` |

- 地址必须是非空字符串。使用 `env:变量名` 时，节点进程也要能读到非空值。
- 普通上游端口必须是 **1 至 65535 的整数**。例如写 `"port":443`。漏填、`null`、`0` 和字符串 `"443"` 均会被拒绝。请勿误用 sing-box 的 `server` 和 `server_port`。
- 使用 XDrive 的 VLESS 出站可省略 `settings.port` 或填 `0`。只保留 `xdriveSettings`、实际仍走 TCP 的出站需要填写端口。直连、阻断、loopback 和监听端口沿用各自的规则。

例如，报错 `custom_outbounds[0].settings.servers[0].port` 时，请检查面板第一个自定义出站里的第一个服务器端口。`kernel.custom_outbound` 指主配置，`kernel.custom_config.outbounds` 指外部文件。错误配置在预检或首次加载时会被拒绝。热更新被拒绝时，原配置继续工作。修正后请重新下发，并用新连接核对实际出口。

### DNS 动态端口

SOCKS、HTTP、VLESS 和 VMess 出站使用域名并在 `streamSettings.sockopt.addressPortStrategy` 中显式选择以下策略时，可以省略 `port` 或填数字 `0`。扁平和旧嵌套写法均支持。`null` 和字符串 `"0"` 无效。

| 策略 | `settings.address` 示例 | 连接时使用的地址和端口 |
| --- | --- | --- |
| `srvPortOnly` | `_proxy._tcp.example.org` | 原域名和 SRV 记录的端口 |
| `srvPortAndAddress` | `_proxy._tcp.example.org` | SRV 记录的目标主机和端口 |
| `txtPortOnly` | `relay.example.org` | 原域名和 TXT 记录的端口 |
| `txtPortAndAddress` | `relay.example.org` | TXT 记录的主机和端口 |

SRV 查询名采用 `_服务._协议.域名` 格式。TXT 记录内容使用 `主机:端口`，例如 `edge.example.org:22418`。只替换端口时，原域名本身也要能解析到目标地址。

例如，以下 SOCKS 出站从 SRV 记录取得目标地址和端口，未设置备用端口。

```json
{
  "tag": "via-srv",
  "protocol": "socks",
  "settings": { "address": "_proxy._tcp.example.org" },
  "streamSettings": { "sockopt": { "addressPortStrategy": "srvPortAndAddress" } }
}
```

**预检不会查询 DNS。** 实际拨号时，如果没有查到可用记录，Xray 可能使用原地址和显式填写的备用端口。没有备用端口时，连接会失败。请勿随意填 `443` 占位。上线前请用新连接核对实际出口。

IP 地址、仅替换地址的 `srvAddressOnly` 和 `txtAddressOnly` 均需有效静态端口。Trojan 和 Shadowsocks 的原生解析器也要求填写非零端口。VLESS 使用 XDrive 时沿用独立的存储配置规则。

### XDrive 存储配置

只有自定义出站使用 XDrive 时才需要检查 `streamSettings.xdriveSettings`。从 Xray 26.12.22 迁移到 26.12.31 时，先备份两端的配置，再按存储服务修改。XDrive 要求通信两端配置匹配的 VLESS 加密参数，出站的 `encryption` 不能填 `none`。

- **S3** 将旧 `s3.endpoint`、`s3.bucket`、`s3.pathStyle` 合并为 `xdriveSettings.endpoint`，填写实际桶的完整 URL，保留网关路径。支持路径式地址和 `https://bucket.example.org` 形式的独立桶域名。不要把对象前缀或凭据写入 URL。
- 将旧 `remoteFolder` 中的对象前缀移到 `s3.prefix`，保留实际签名区域 `s3.region`。新版 `remoteFolder` 是 `endpoint` 的别名，同时填写时两者必须相同。两端应使用同一桶和前缀，独立监听应使用不同前缀。
- **Google Drive** 将 `"service":"Google Drive"` 改成 `"service":"google-drive"`。已使用 `google-drive` 的无需改名。保留客户端 ID、客户端密钥、刷新令牌的顺序。

下面是新版 S3 的 `xdriveSettings` 内容。使用临时凭据时，将会话令牌作为 `secrets` 第三项。

```json
{
  "service": "s3",
  "endpoint": "https://storage.example.org/gateway/my-bucket",
  "s3": {"region": "us-east-1", "prefix": "relay-a"},
  "secrets": ["ACCESS_KEY_ID", "SECRET_ACCESS_KEY"]
}
```

节点不会自动推断桶地址。预检通过后，请在受控的存储空间验证两端能双向传输并确认对象所在的桶和前缀。仅建立本地监听无法验证存储权限。

### 节点自动转换

单目标、单用户的旧 `vnext` 和受支持的单目标 `servers` 会在内存中转换。下例中的 VLESS 出站保留旧顶层 `mux`，仍使用原有 TCP 复用和独立的 UDP 池。请勿把另一套 `settings.multiplex` 叠加到它上面。

```json
{"tag":"relay","protocol":"vless","settings":{"vnext":[{"address":"relay.example.org","port":443,"users":[{"id":"11111111-1111-4111-8111-111111111111","encryption":"none"}]}]},"mux":{"enabled":true,"concurrency":8,"xudpConcurrency":2,"xudpProxyUDP443":"reject"}}
```

HTTP 和 SOCKS 的旧单账号对象保留认证语义。空用户名仍可能代表已启用认证。完整范围见[自定义出站说明](../docs-custom-outbounds.md#xray-261231-兼容说明)。

### Shadowsocks 和 Trojan 出站复用

旧顶层 `mux` 需要对端入站支持。下表只适用于 node-u 的 **Shadowsocks、Trojan 自定义出站**，不涉及客户端连入本机的开关、VLESS、VMess 或 XHTTP 的复用。

| 对端入站 | 开启旧式 Mux 的实测表现 | 处理建议 |
| --- | --- | --- |
| 原版 Xray 26.12.22、26.12.31 | 无法收发，对端可能将 `v1.mux.cool:9527` 当成普通目标 | 仅关闭该出站的旧式 Mux，或协调使用兼容对端 |
| 原版 Xray 26.11.9、使用本版兼容补丁的 node-u | 测试组合可正常收发 | 保留原有设置，按实际部署复测 |

遇到上述不通情况时，找到对应出站中与 `protocol` 同级的 `mux`，将里面的 `enabled` 设为 `false`，或删除该出站的 `mux` 对象。其他出站保持原设置。分别验证两条并发 TCP 连接、关闭其中一条后另一条继续收发，以及 UDP 双向回包。预检只能检查本地配置，无法判断对端的复用能力。

### 需要人工确认

旧内核可能忽略 `freedom.settings.firewall` 或 VLESS、VMess 的 `settings.multiplex`。新版可能实际执行这些字段。若要维持原行为，删除原先被忽略的字段。若决定使用新行为，在对应的出站上显式声明 `"xray_schema":"26.12"`，保留一份希望执行的策略。它是 node-u 的配置标记，交给 Xray 之前会移除。

```json
{"tag":"local","protocol":"freedom","xray_schema":"26.12","settings":{"firewall":[{"action":"allow","ip":["127.0.0.1/32"]}]}}
```

**检查旧规则里的 `reply`。** Xray 26.11.9 忽略 `freedom` 和 `direct` 的 `settings.finalRules[i].reply`。26.12.22 和 26.12.31 都会处理该字段。比如 `"reply":{"type":"http"}` 可使原本静默阻断的连接收到 HTTP 403。要延续旧行为，只删除 `reply`，保留阻断规则本身。确需回复时，在该出站声明 `"xray_schema":"26.12"`，并确保规则为 `block`。`allow` 规则不能带回复。未确认的非空值（包括 `{}`）会使预检或更新失败。

`finalRules` 和 `firewall` 同在时，非空值必须一致。`firewall: []` 是显式空列表，不能当作省略或 `null`。显式声明也不能解除新旧字段冲突。多目标或多用户配置要拆成多条有独立标签的出站，核对路由后再启用。

### 旧版已不支持

Xray 26.11.9 和 26.12.31 均不支持下面的 `proxySettings`。面板 `proxy_tag` 也会产生这种写法。需要出口串联时，应核对实际出站标签，并在 `streamSettings.sockopt.dialerProxy` 指向已配置的下一级。

```json
{"tag":"legacy","protocol":"freedom","proxySettings":{"tag":"next"}}
```

## 升级前后如何确认

1. 保存当前节点程序、对应版本的 `xbctl`、主配置、外部文件和面板下发的路由与出站配置。使用容器时另记原镜像摘要、配置挂载和持久数据卷。妥善保管证书和凭据。
2. 在与实际部署相同的工作目录、凭据环境和挂载下，用**准备升级的新版程序**执行 `./xboard-node -check-config -c /实际路径/config.yml`。机器子节点内核未知时，仅能核对本地语法。面板下发的规则和缺少的 Geo 数据需要启动后确认。预检无法判断远端客户端是否开启了 Mux。
3. 启动后用 `xboard-node -v` 核对节点为 v2.5.5、Xray 为 26.12.31。受管节点可用 `xbctl log` 逐节点查看。用日常客户端确认认证、新旧连接、实际出口、限速和双向流量上报。若客户端使用旧式通用 Mux，请保留原开关，验证两条 TCP 流和 UDP 收发。自定义出站另按[对端兼容说明](#shadowsocks-和-trojan-出站复用)检查。XHTTP 的连接复用需要单独核对。
4. 机器模式按实际应运行的子节点逐个检查。零用户节点应等待用户，已配置用户的节点须能实际转发。健康端口响应不能代替业务核对。若日志提示用户 ID 重复或不同账号使用了相同的有效凭据，请先修正面板或独立运行的用户名单，再核对授权和收发。

## 回退

从 v2.5.3 升级的部署可恢复至原版。先将面板的路由和出站改回兼容的原写法，再还原对应的本地配置和程序。保留当前有效用户名单、已撤销权限以及未确认的流量批次，不要覆盖持久化数据。旧内核可能忽略 `userLevel`，所以只更换二进制程序可能改变实际出口。使用 `tsudoku` 时，要协调两端恢复旧版本支持的掩码与参数。依赖 `reply` 的部署还要核对客户端响应，旧版的 `finalRules` 不会发送该回复。回退后重新核对授权、接入、路由、计量和历史查询。

**使用 XDrive 时先核实回退版本支持的配置。** 回到 26.12.22 时，两端同步恢复原 S3 字段和对象前缀，重新验证读写。`google-drive` 在这两个版本均可用。v2.5.3 内置的 26.11.9 不支持上述 XDrive 配置，回退前请先恢复该版本可用的出站方案。

受管升级失败时检查安装器报告的恢复结果。升级成功后若决定退回，需人工恢复。Docker Compose 由管理员按原镜像摘要、原配置和原数据挂载重建。v2.5.2 不含 v2.5.3 的 Vision 与 loopback 计量修复，不建议将它作为日常回退目标。
