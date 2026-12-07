# water

[English](./README.md) | **简体中文**

Water 是 [Melon Work](https://github.com/melon-work/melon) 的 AI 代理套件：十一个插件，共同提供代理循环、会话、上下文装配、权限、模型访问、工具、技能、记忆和 MCP，以及可选的电脑操控和手机操控能力。

每个插件都是一个独立进程，通过 melon 协议与 Melon 宿主以及其他插件通信。它们一起发布，而且 `water-agent` 依赖其余大部分插件，所以放在同一个仓库里。

## 插件

| 目录 | ID | 职责 |
|------|----|------|
| `water-agent` | `#water-agent` | 代理循环：轮次状态机、内外双循环、熔断、子代理 |
| `water-session` | `#water-session` | 会话账本与配置，以及前端对接的门面 |
| `water-context` | `#water-context` | 单会话的上下文窗口：装配、压缩、仓库地图 |
| `water-guard` | `#water-guard` | 权限引擎、审批代理和审计记录 |
| `water-llm` | `#water-llm` | 模型供应商池、凭据保管和用量记账 |
| `water-tools` | `#water-tools` | 工具注册表与执行语义。它同时是 `tools` 贡献点的 owner |
| `water-skills` | `#water-skills` | 技能目录与按需加载 |
| `water-memory` | `#water-memory` | 持久化知识：记忆的增删改查和关键词召回 |
| `water-mcp` | `#water-mcp` | MCP 服务端生命周期和第三方工具注入 |
| `water-usecomputer` | `#water-usecomputer` | 可选：电脑操控用的多显示器截图和鼠标键盘注入 |
| `water-usemobile` | `#water-usemobile` | 可选：经 adb 的安卓设备截屏和输入注入 |

## 安装

在 Melon 的插件市场里安装，套件在市场里是一张卡片，带“全部安装”按钮。[melon](https://github.com/melon-work/melon/releases) 发布的桌面构建已经自带它。插件包挂在本仓库的 [Releases](https://github.com/melon-work/water/releases)。

## 环境要求

- 一个正在运行的 Melon 宿主。可以取 [melon](https://github.com/melon-work/melon/releases) 发布的桌面构建，也可以取 [melon-core](https://github.com/melon-work/melon-core) 发布的单独宿主包。
- Rust，使用较新的稳定版工具链。
- 协议 SDK：把 [melon-rpc](https://github.com/melon-work/melon-rpc) 克隆到本仓库旁边。插件通过相对路径引用它。

```text
<parent>/melon-rpc/     SDK
<parent>/water/         本仓库
```

## 构建

manifest 指向的是 debug 构建产物，所以开发用途下直接 `cargo build` 即可：

```sh
for d in water-*; do (cd "$d" && cargo build); done
```

## 加载插件

把本仓库的目录加进 `melon-sys.toml` 的 `plugin.dirs`。宿主只扫描一层目录，所以十一个插件都会被识别：

```toml
[plugin]
dirs = ["<parent>/water"]
```

## 说明

- 大部分 Water 插件的面板和设置页属于 Web 前端，公开在 [melon-ui](https://github.com/melon-work/melon-ui)。两个仓库请使用同名的标签。
- `water-usemobile` 内含 `scrcpy-server` v1.17，它由 [Genymobile/scrcpy](https://github.com/Genymobile/scrcpy) 的源码构建，许可为 Apache-2.0。见 [THIRD-PARTY-NOTICES.md](./THIRD-PARTY-NOTICES.md)。

## 许可证

[Apache-2.0](./LICENSE)
