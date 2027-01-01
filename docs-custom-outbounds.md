# 自定义出站

在 **xboard-u → 节点管理 → 编辑节点 → 高级设置 → 自定义出站** 填写 JSON 数组，然后保存高级设置及外层节点。这里是面板设置，不是服务器本地 `config.yml`。此功能从面板和节点 v1.1.3 起提供。

若需由服务器本地管理出站，可使用另一入口 [`kernel.custom_config`](docs/CUSTOM-CONFIG.md)，在文件顶层的 `outbounds` 数组中填写原生配置；本地与面板出站可同时存在，标签不要重复。

## Sing-box 原生格式

**Naive 出站需要单独的构建选项。** 默认发布构建未启用 `with_naive_outbound`。若使用自行编译的节点，请按实际构建选项配置出站。[独立运行指南](docs/STANDALONE.md) 中的 Naive 示例用于接收客户端连接，不依赖此出站选项。

服务端实际使用 Sing-box 时，可以直接使用官方原生结构，不必套 `protocol/settings`：

```json
[
  {
    "tag": "example-socks-singbox",
    "type": "socks",
    "server": "127.0.0.1",
    "version": "5",
    "server_port": 1234,
    "username": "testuser",
    "password": "testpass"
  }
]
```

示例连接本机 `127.0.0.1:1234` 的 SOCKS5 服务，不是创建一个新的 SOCKS 监听服务。`testuser`、`testpass` 为示例账号密码，使用时替换；无认证时删除 `username`、`password`。标签 `example-socks-singbox` 与下方路由引用配套，修改时须保持一致。

原生 `detour`、`tls`、`transport`、拨号参数等字段保留在原位置，不会被折叠进 settings 或静默删除。`detour`、selector/urltest 的 `outbounds` 与 `default` 引用会按实际标签检查；依赖环会拒绝应用。能否使用某种协议或参数，最终取决于节点端所嵌入的 Sing-box 版本，面板不会使内核不支持的参数自动生效。

## Xray 原生格式

服务端实际使用 Xray 时，直接填写原生 outbound 对象组成的数组：

```json
[
  {
    "tag": "example-socks-xray",
    "protocol": "socks",
    "settings": {
      "address": "127.0.0.1",
      "port": 1234,
      "user": "testuser",
      "pass": "testpass"
    }
  }
]
```

上例把 `example-socks-xray` 指向本机 `127.0.0.1:1234`，请替换示例账号和密码。无需认证时一起删除 `user`、`pass`。路由用 `tag` 选择出站，`streamSettings` 和 `sendThrough` 等原生参数仍由 Xray 解析。

### Xray 26.12.31 兼容说明

xboard-node-u v2.5.5 使用 Xray 26.12.31。下列检查适用于面板下发和服务端本地的 Xray 出站。没有自定义出站时，无需添加 `xray_schema` 或调整客户端的 Mux 开关。

- VLESS、VMess、Trojan、Shadowsocks、HTTP 和 SOCKS 的普通上游需要非空 `address` 和 **1 至 65535 的整数 `port`**。两者都填在 `settings` 中，旧格式则填在同一个 `vnext[0]` 或 `servers[0]` 中。请勿用 sing-box 的 `server`、`server_port` 代替。详见[字段位置和错误处理](docs/UPGRADE-XRAY-26.12.md#核对上游地址和端口)。
- SOCKS、HTTP、VLESS 和 VMess 出站用域名从 SRV 或 TXT 记录获取端口时，可省略 `port` 或填数字 `0`。填入的非零端口可能在查询失败时被使用。详见[DNS 动态端口和备用端口](docs/UPGRADE-XRAY-26.12.md#dns-动态端口)。
- VLESS 使用 XDrive 传输时可省略前置端口或填 `0`。旧 S3 配置需要改用完整桶 URL 和 `s3.prefix`，旧服务名 `Google Drive` 改为 `google-drive`。详见[XDrive 存储配置](docs/UPGRADE-XRAY-26.12.md#xdrive-存储配置)。
- 旧 VLESS、VMess 的 `settings.vnext` 支持一个目标和一个用户。Trojan、Shadowsocks 的 `settings.servers` 支持单个目标。HTTP、SOCKS 允许不填账号、使用空列表或填一个账号。旧嵌套账号的用户名即使为空也会保留认证，请勿直接删掉该账号对象。多个目标请拆成不同出站并分别设置路由。同一项请选用一种格式。
- 旧顶层 `mux` 可继续用于 VLESS、VMess、Trojan、Shadowsocks 和 Hysteria 2。旧并发为 0 到 128 时按 128 处理。`xudpConcurrency` 为 0 时沿用主池，负数时 UDP 通过该出站单独转发，正数时使用独立池。UDP/443 仍按旧的 `reject`、`allow` 或 `skip` 处理。保留旧写法时不要同时配置 `settings.multiplex`。
- Shadowsocks、Trojan 出站开启旧式 Mux 时，与原版 Xray 26.12.22、26.12.31 的对应入站实测无法收发。仅将受影响出站的 `mux.enabled` 设为 `false`，或使用兼容对端。详见[对端兼容和收发验证](docs/UPGRADE-XRAY-26.12.md#shadowsocks-和-trojan-出站复用)。
- 26.12.31 已移除 `sudoku`。检查 `streamSettings.finalmask` 里的 TCP、UDP 掩码以及 XHTTP 的下载设置。请先核对通信两端的支持和参数，不能直接把类型名改成 `tsudoku`。
- 出站串联用 `streamSettings.sockopt.dialerProxy` 指向另一个有效标签。Xray 26.11.9 和 26.12.31 均不支持旧的 `proxySettings`，也请移除会生成它的 `proxy_tag`。
- 默认 `block` 仍然立即阻断且不回复。显式配置的 `blackhole` 保留原生响应和弃用提示。`firewall` 与 `finalRules` 同时提供时，策略必须一致。显式空数组仍算一份策略。

**以下字段可能在升级后开始生效。** 旧版可能忽略 `settings.multiplex`、单独提供的 `settings.firewall` 和 `freedom` 或 `direct` 的 `settings.finalRules[i].reply`。例如，旧规则中的 HTTP 回复可能让客户端收到 403。原有 `finalRules` 未填 `reply` 或填 `null` 时无需改动。

要保持原行为，请移除原先无效的字段。若要启用新行为，请在**对应出站对象**上添加 `"xray_schema": "26.12"`，和 `protocol` 同级，并移除冲突的旧设置。`reply` 仅可用于 `block` 规则。未确认时，node-u 会指出来源和字段并拒绝该配置。详见[配置迁移与回退](docs/UPGRADE-XRAY-26.12.md)。

例如，以下片段可合并到已有的扁平 VLESS 出站。保留原有地址、端口、身份、传输及加密参数。

```json
{
  "xray_schema": "26.12",
  "settings": {
    "multiplex": {
      "maxInnerConns": 128,
      "xudpMaxInnerConns": 2,
      "xudpProxyUDP443": "reject"
    }
  }
}
```

升级前备份原配置，用候选程序执行 `xboard-node -check-config -c /实际路径/config.yml`。本地预检只针对已知输入，面板下发内容及缺少的 Geo 数据会在节点取得完整配置时再检查。切回旧程序时一并恢复旧配置，尤其要核对出站的实际允许范围。

## 兼容旧面板格式

已有的 sing-box 旧面板格式可以继续使用，无需批量改写。以下示例使用旧的 `protocol` 和 `settings` 字段。

```json
[
  {
    "tag": "example-socks-singbox",
    "protocol": "socks",
    "settings": {
      "server": "127.0.0.1",
      "server_port": 1234,
      "version": "5",
      "username": "testuser",
      "password": "testpass"
    }
  }
]
```

上面是 **Sing-box 的旧面板格式**：节点端把 protocol 转成 type，展开 settings。旧 `proxy_tag` 转成原生 `detour`。不要在一项中混写 Sing-box 的 `type` 和旧 `protocol/settings`。Xray 链式出站见上方[兼容说明](#xray-261231-兼容说明)。

协议内部参数不是通用的：例如 Xray 的 servers/users 与 Sing-box 的 server/server_port 不会自动互译。切换服务端内核时，须换用对应参数。

## 保存与应用规则

- 只填写出站数组 `[]`，不要粘贴整份配置或外层 `{"outbounds": [...]}`。
- tag 必须非空且唯一；不能与服务器本地自定义出站重复。允许显式替换默认的 direct/block 标签，但请确保相关规则仍能使用。
- 标签引用区分大小写；不允许引用自身、未知标签或构成依赖环。节点端会同时考虑本地配置中的附加出站。
- 面板检查数组、对象和混合格式；面板不掌握运行实例的最终内核和本地全部标签，内核格式与完整引用检查在节点端执行。
- Sing-box 的 type 原生出站不能交给 Xray；Xray 专用顶层参数不能通过旧面板包装交给 Sing-box。不会静默转换或忽略错误格式。
- 保存、重开、REST 和 WebSocket 下发保留原生字段及 `{}` 空对象。仅推送到服务端，不进入客户端订阅。
- 先更新节点端，再保存原生配置。旧格式数据保留，不新增数据库迁移；旧节点端不支持新的原生 Sing-box 出站。

使用示例前，请将地址、端口、标签和凭据替换为实际值。保存后用新连接核对出口和双向收发。

参考：[Sing-box SOCKS](https://sing-box.sagernet.org/configuration/outbound/socks/)、[Sing-box 拨号字段](https://sing-box.sagernet.org/configuration/shared/dial/)、[Xray SOCKS](https://xtls.github.io/config/outbounds/socks.html)、[Xray 出站结构](https://xtls.github.io/config/outbound.html)。
