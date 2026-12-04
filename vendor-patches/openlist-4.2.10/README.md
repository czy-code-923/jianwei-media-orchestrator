# OpenList 4.2.10 依赖修订版 jw.1

以 OpenList 官方 `v4.2.10`、提交 `7c26f1012c2951441233dce4ef309753fc76165d` 为基线，仅更新依赖与 Go 工具链。保留全部 94 个驱动、官方前端和原 AGPL 授权；网盘协议与授权范围不变。

发布资产位于媒体管家仓库的 **`openlist-v4.2.10-jw.1` 预发布版本**，不会替代媒体管家正式版本或被普通自动更新误选。

## 验证与构建

下载该依赖版本的 `SHA256SUMS`、对应源码、镜像及 `release.json`。先执行 `sha256sum -c SHA256SUMS`。源码包包含官方前端、完整 Go 源码、更新后的 go.mod/go.sum、来源和哈希清单；执行源码目录中的 `./build-jianwei.sh`，使用固定摘要的 Go 1.27.4 镜像生成 Linux amd64 静态二进制。

`dependencies.patch` 记录相对官方标签的模块变更。源码及镜像不包含部署配置、账号、数据库或凭据。镜像以固定摘要的官方 OpenList 镜像为底，仅替换 `/opt/openlist/openlist`。镜像加载后应比对 `release.json` 中的完整 Image ID，不依赖可变标签。

## 已知告警边界

对实际二进制执行 govulncheck 后，原先 10 项告警中的 8 项已消除。还保留旧 AWS SDK 的 `GO-2022-0635`、`GO-2022-0646` 两项历史 S3 客户端加密设计告警；数据库未给出可直接升级消除的修复版本。本实例未配置 S3 加密存储，这不等于二进制不存在这些包，也不能据此宣称零漏洞。不要启用旧 S3 加密功能，应另外评估并迁移。

## 部署与恢复

1. 先确认无活动播放/上传，保存当前挂载的加密快照并执行媒体管家加密备份。
2. 校验并 `docker load` 发布镜像，核实完整 Image ID。
3. 用宿主机管理器只更新 `.env` 的 `OPENLIST_IMAGE`，保留其他配置，并重建 OpenList。让媒体管家从加密快照恢复挂载。
4. 检查驱动目录、挂载数量和状态，再测试真实原文件 Range。失败时恢复旧 `OPENLIST_IMAGE` 并重新恢复快照。不要删除网盘账号重建授权。

生产 `.env` 使用镜像不可变 ID。后续媒体管家升级会保留这个值。迁移到新主机时，先校验、加载本依赖镜像，再还原加密备份；只复制 `.env` 而没有对应镜像会导致启动失败。完整源码与镜像应随灾备一起保留。管理端口继续仅绑定回环地址，不为修补依赖开放公网。

官方来源：[OpenList](https://github.com/OpenListTeam/OpenList/tree/v4.2.10)、[官方前端](https://github.com/OpenListTeam/OpenList-Frontend/releases/tag/v4.2.10)、[GO-2022-0635](https://pkg.go.dev/vuln/GO-2022-0635)、[GO-2022-0646](https://pkg.go.dev/vuln/GO-2022-0646)。
