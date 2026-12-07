# water

**English** | [简体中文](./README.zh-CN.md)

Water is the AI agent suite of [Melon Work](https://github.com/melon-work/melon): eleven plugins that together provide the agent loop, sessions, context assembly, permissions, model access, tools, skills, memory and MCP, plus optional computer-use and mobile-use capabilities.

Every plugin is an independent process that talks to the Melon host and to the other plugins over the melon protocol. They are released together, and `water-agent` depends on most of the others, so they live in one repository.

## Plugins

| Directory | ID | Role |
|-----------|----|------|
| `water-agent` | `#water-agent` | The agent loop: turn state machine, inner and outer loop, circuit breaker, subagents |
| `water-session` | `#water-session` | Session ledger and configuration, and the facade the front end talks to |
| `water-context` | `#water-context` | Per-session context window: assembly, compaction, repository map |
| `water-guard` | `#water-guard` | Permission engine, approval broker and audit trail |
| `water-llm` | `#water-llm` | Model provider pool, credential custody and usage accounting |
| `water-tools` | `#water-tools` | Tool registry and execution semantics. It also owns the `tools` contribution point |
| `water-skills` | `#water-skills` | Skill catalogue and on-demand loading |
| `water-memory` | `#water-memory` | Persistent knowledge: memory CRUD and keyword recall |
| `water-mcp` | `#water-mcp` | MCP server lifecycle and third-party tool injection |
| `water-usecomputer` | `#water-usecomputer` | Optional: multi-monitor screenshots and mouse or keyboard injection for computer use |
| `water-usemobile` | `#water-usemobile` | Optional: Android screen capture and input injection over adb |

## Install

In Melon, install it from the plugin market, where the suite is listed as one card with an install-all button. The desktop builds on [melon](https://github.com/melon-work/melon/releases) ship with it already. The plugin packages are attached to this repository's [Releases](https://github.com/melon-work/water/releases).

## Requirements

- A running Melon host. Take it from the desktop builds on [melon](https://github.com/melon-work/melon/releases), or from the standalone host builds on [melon-core](https://github.com/melon-work/melon-core).
- Rust, with a recent stable toolchain.
- The protocol SDK: clone [melon-rpc](https://github.com/melon-work/melon-rpc) next to this repository. The plugins reference it by relative path.

```text
<parent>/melon-rpc/     the SDK
<parent>/water/         this repository
```

## Build

The manifests point at debug builds, so a plain `cargo build` is enough for development use:

```sh
for d in water-*; do (cd "$d" && cargo build); done
```

## Loading the plugins

Add this repository's directory to `plugin.dirs` in `melon-sys.toml`. The host scans one level deep, so all eleven plugins are picked up:

```toml
[plugin]
dirs = ["<parent>/water"]
```

## Notes

- The panels and settings pages of most Water plugins are part of the web front end, published in [melon-ui](https://github.com/melon-work/melon-ui). Use matching tags of the two repositories.
- `water-usemobile` bundles `scrcpy-server` v1.17, built from [Genymobile/scrcpy](https://github.com/Genymobile/scrcpy) under Apache-2.0. See [THIRD-PARTY-NOTICES.md](./THIRD-PARTY-NOTICES.md).

## License

[Apache-2.0](./LICENSE)
