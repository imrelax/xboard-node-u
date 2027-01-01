# xboard-node-u 升级与回退指南（v2.5.2 起）

**从 v2.5.3 起，仅支持从 v2.5.2 或更高版本直接升级。** 旧版 `xbctl upgrade` 可能直接下载最新正式版，不会自动先装 v2.5.2。

运行 `xboard-node -v`，用首行显示的节点程序版本选择升级方式。Docker 用户在容器内运行该命令。面板和内核的版本号不参与判断。

| 当前部署 | 升级方式 |
| --- | --- |
| systemd / OpenRC，低于 v2.5.2 | 先用 [v2.5.2 安装脚本](#首次升级)升至 v2.5.2，[核验各节点](#升级后核对)后再升级到更高版本 |
| systemd / OpenRC，v2.5.2 及以上 | 有更新的正式版时，可直接执行 `xbctl upgrade`。详见[后续升级](#后续升级) |
| Docker Compose | 按[容器升级步骤](#docker-compose)预检并更换镜像。低于 v2.5.2 时先切换到 v2.5.2，核验通过后再切换到目标版本 |
| 全新安装 | 直接安装最新正式版，无需先安装 v2.5.2 |

**升级到 v2.5.5**　当前为 v2.5.2 或 v2.5.3 时可直接升级，无需安装中间版本。Xray-core 从 26.11.9 更新至 26.12.31，sing-box 保持 1.14.11。

## 升级前

- **使用 Xray 自定义配置**　先核对[路由、出站和传输掩码](UPGRADE-XRAY-26.12.md)，同时备份面板规则和本地文件。默认 Xray 配置无需添加新字段。
- **接入面板**　`panel.url` 应为 HTTP(S) 基址，可保留部署子路径。若地址含用户名、密码、查询参数或片段，先移除这些内容。令牌继续使用原有凭据字段或环境变量。请确认面板下发的 WebSocket 地址指向可信服务。
- **配合面板使用新功能**　只升级内核和日志菜单无需同步更新面板。要用[迁移前即时上报](v2.4%20-%20lastest%20二次开发功能说明.md#迁移前即时上报)或[请求头认证](LOGGING.md#节点认证与代理日志)，先更新至 Xboard-u v2.5.5，同步更新管理端资源和 WebSocket 服务，再升级相关节点。两项功能可独立使用。
- **自定义 sing-box 路由或 DNS**　从低于 v2.5.2 的版本升级时，请先检查本地配置和面板下发的规则。例如，`reject` 动作中多余的 `outbound` 会被拒绝。只修改不适用于该动作的字段，其他动作可能仍需要它们。详见[规则迁移示例](CUSTOM-CONFIG.md#升级到-sing-box-11411)。默认规则无需手动修改。
- 备份旧版程序或镜像、配置、凭据、证书、缓存和自定义文件，记录当前绑定和服务状态。**重启与回退都会中断已有连接**，请预留维护窗口。

## 首次升级

**低于 v2.5.2 的受管节点，请先完成[升级前准备](#升级前)，再按系统选择下方脚本。** 即使已有更新的正式版，也请保留 `TAG=v2.5.2`。

请勿用旧版 `xbctl upgrade --version v2.5.2` 代替。指定版本只能选择下载目标。旧版 `xbctl` 在 systemd 上沿用原有检查流程，在 OpenRC 上调用本机保存的旧脚本，两者都可能漏掉启动失败的子节点。

以下命令从[同一版本的发布页](https://github.com/Toto0912/xboard-node-u/releases/tag/v2.5.2)下载安装脚本和校验清单。请以 root 在一个空目录中运行，按系统只选一组。需要 `curl`、CA 证书和 `sha256sum`。下载或校验失败时，请先排查原因。

**Debian、Ubuntu 等 systemd 系统**

```sh
TAG=v2.5.2
URL="https://github.com/Toto0912/xboard-node-u/releases/download/$TAG"
curl -fsSL "$URL/install.sh" -o install.sh &&
  curl -fsSL "$URL/SHA256SUMS.txt" -o SHA256SUMS.txt &&
  grep '  install\.sh$' SHA256SUMS.txt | sha256sum -c - &&
  bash ./install.sh upgrade --version "$TAG"
```

**Alpine / OpenRC**

```sh
TAG=v2.5.2
URL="https://github.com/Toto0912/xboard-node-u/releases/download/$TAG"
curl -fsSL "$URL/install-alpine.sh" -o install-alpine.sh &&
  curl -fsSL "$URL/SHA256SUMS.txt" -o SHA256SUMS.txt &&
  grep '  install-alpine\.sh$' SHA256SUMS.txt | sha256sum -c - &&
  sh ./install-alpine.sh upgrade --version "$TAG"
```

脚本执行后，请先[核对升级结果](#如何判断升级结果)和[各节点的实际运行情况](#升级后核对)。**如果目标就是 v2.5.2，核验通过后无需再执行 `xbctl upgrade`。** 如需升级到更高版本，请按[后续升级](#后续升级)操作。

新安装器遇到缺少逐节点检查能力的目标版本会在替换前退出。升级失败时，自动回滚仍可恢复原有的旧版本。

升级检查仅在 `/run/xboard-node-upgrade` 存放临时请求和结果。若主机上曾运行使用旧检查目录的测试版，且普通用户节点重启时报 `port-hopping: permission denied`，请先核实 `/run/xboard-node` 的属主、访问权限和现有服务用途。新版不会改动旧目录。保留已有的 HY2 端口跳跃状态，勿直接删除目录、放宽权限或切换状态路径。

## 后续升级

对于 systemd / OpenRC 部署，先确认节点程序和 `xbctl` 均为 v2.5.2 或更高版本，各节点运行正常。备份当前配置和程序后，以 root 身份执行下列命令之一。

| 目标 | 命令 |
| --- | --- |
| 升级到最新正式版 | `xbctl upgrade` |
| 指定升级到 v2.5.5 | `xbctl upgrade --version v2.5.5` |

从 v2.5.2 起可直接升级到后续正式版，无需逐个安装中间版本。完成后请[核对版本和各节点的实际收发](#升级后核对)。

## Docker Compose

容器镜像仅包含节点程序，无需在宿主机运行安装脚本或 `xbctl upgrade`。**当前镜像早于 v2.5.2 时，先用 v2.5.2 完成一次预检、重建和核验，再用目标版本重复这些步骤。** 当前为 v2.5.2 或 v2.5.3 的部署可直接切换到 v2.5.5。

请在原 Compose 项目目录操作，保留挂载目录、证书、缓存、流量数据和日志。先记录旧镜像的标签或摘要。若使用会被覆盖的 `:local` 或 `:latest` 标签，先给运行中的镜像另打一个本地标签，供回退使用。

使用[仓库示例](../compose.yaml)和本仓库发布的镜像时，移除 `xboard-node` 服务的 `build: .`，按本次目标设置 `image`。

| 本次目标 | `image` |
| --- | --- |
| 首次过渡到 v2.5.2 | `ghcr.io/toto0912/xboard-node-u:v2.5.2` |
| 升级到 v2.5.5 | `ghcr.io/toto0912/xboard-node-u:v2.5.5` |

保持旧容器运行，先拉取镜像并用现有挂载和环境变量预检。旧版单文件挂载请将 `-c` 后的路径替换为容器内的实际配置路径。

```sh
docker compose pull xboard-node &&
  docker compose run --rm --no-deps xboard-node -check-config -c /etc/xboard-node/config/config.yml
```

如果使用本地构建，请保留 `build: .` 和本地镜像名。在对应版本的源码目录构建，例如 v2.5.5 使用 `docker compose build --build-arg VERSION=v2.5.5 xboard-node`。首次过渡时使用 v2.5.2 源码和 `VERSION=v2.5.2`。跳过 `docker compose pull`，执行上面的 `docker compose run` 预检。Dockerfile 未指定版本时默认为 `dev`。

**预检失败时先修正配置，保留旧容器。** 预检通过后再重建容器并核对版本和启动日志。

```sh
docker compose up -d --no-build --force-recreate xboard-node
docker compose exec xboard-node xboard-node -v
docker compose logs --tail 100 xboard-node
```

容器部署需自行核对面板绑定、监听端口和真实客户端收发。若有应运行的节点无法启动，改回旧镜像和对应配置，再执行上面的重建与核验步骤。Docker 不会自动执行宿主机安装器的回滚。

## 如何判断升级结果

受管安装器先用候选版本预检本地配置。已知本地错误会在替换文件前被拦截。无法取得机器子节点的实际内核时，只检查共享设置及文件语法，会提示 `syntax only`。面板规则、实际内核和动态绑定仍需在启动后确认。`/healthz` 延续原有存活检查语义，返回 200 不能证明每个节点都能收发。

例如，`startup verified: running=2 waiting_users=1 empty_machines=0` 表示两个节点已应用配置并运行，另一个节点取得明确空用户名单且原生规则通过，暂未启动监听。空机器单独计数。尚未取得完整名单、授权失败和发现失败都不能作为空机器或空用户名单通过。

- 出现 `Xray: local checks cannot determine whether a client enables Mux` 时，表示本地预检无法判断远端客户端的 Mux 开关。此提示本身不表示升级失败，请用实际客户端验证 TCP 和 UDP 收发。
- 失败信息中的 `#1-…` 对应归一化后第一个实例，结合节点 ID 定位。`configuration_rejected` 表示配置被拒绝。查看[配置更新事件](LOGGING.md#配置更新结果)后再处理。
- 程序停止、启动稳定观察和逐节点核验分别计时。确认新主进程稳定后，逐节点等待默认 180 秒。可通过环境变量 `XBOARD_NODE_UPGRADE_TIMEOUT` 设置 1 至 900 秒。回滚使用独立的等待时间。重新发现不会延长同一次等待。
- 空绑定保持停机，首次独立安装生成示例后也不会启动。保留非空绑定的受管升级成功时会启动服务，包括原先人工停止的服务。已有部署的开机自启设置保持原样。
- 升级失败会尝试回滚一次。按输出分别核对旧文件、旧进程和各节点。旧版不支持逐节点确认时，提示“业务待确认”。即使文件已恢复，也要检查旧服务能否稳定运行。若面板仍在下发错误配置，先修正面板再恢复。原来停机的部署在回滚后应保持停机。
- 逐节点核验不产生测试用户或主动探测流量。有空用户名单的节点应在首个用户到达后再验证。

## 升级后核对

通过 systemd 或 OpenRC 安装的节点，可在主机执行以下命令。

```sh
xboard-node -v
xbctl version
xbctl status
xbctl log
```

1. **核对程序版本。** 升级到 v2.5.5 后，`xboard-node -v` 首行应以 `xboard-node v2.5.5` 开头，内核行应包含 `Xray 26.12.31` 和 `sing-box 1.14.11-xboard.1`。配套的 `xbctl version` 应显示 v2.5.5。若刚完成首次过渡，先确认程序版本为 v2.5.2。
2. **核对各节点。** 在交互终端运行 `xbctl log` 后，按编号选择节点。若历史已关闭或不可用，改用 `xbctl service logs` 查看原始服务日志。Docker 部署使用 [Docker Compose](#docker-compose) 一节的容器命令。核对每个应运行节点的端口和实际收发。
3. **核对版本上报。** 使用 Xboard-u v2.5.2 或更高版本时，等待下一轮完整负载上报，再刷新「服务器管理」或「节点管理」。机器模式的节点共用绑定机器上报的版本。若版本留空或显示「未上报」，请先确认服务已用新程序重启，并核对负载上报是否成功。[查看面板入口与筛选规则](v2.4%20-%20lastest%20二次开发功能说明.md#节点版本上报)
4. **核对实际业务。** 自定义出站请用新连接确认出口。使用 XUDP 时检查 UDP 回包和双向流量上报。使用 Vision 或 `loopback` 时检查上下行用量和限速。启用请求头认证时，再核对配置同步、用户读取及 WebSocket 连接。

## 升级成功后需要回退

先备份当前数据并核对待报流量。保留批次目录、面板地址和节点 ID，避免用旧备份覆盖尚未确认的流量。需要一并回退面板时，先按[请求头认证回退步骤](LOGGING.md#节点认证与代理日志)恢复兼容的认证方式。

从 v2.5.5 回到 v2.5.3 前，先恢复旧内核能识别的路由、出站及传输设置，再还原对应程序和 `xbctl`，或使用旧镜像和原挂载重建容器。详见 [Xray 回退说明](UPGRADE-XRAY-26.12.md#回退)。退回后不再支持迁移前即时上报和请求头认证。**回退到 v2.5.2 还会重新引入 Vision 下行漏计、限速失效和 `loopback` 重复计量的风险。**
