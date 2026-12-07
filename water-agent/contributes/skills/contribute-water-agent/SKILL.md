---
name: contribute-water-agent
description: 如何编写并向 water 贡献子代理与预设——agents/*.json 字段全解（persona/tools/loop/approval）、presets 上下文预设、全贡献零默认模型
---

# 向 water 贡献子代理与预设（water-agent 域）

本域 owner 是 `#water-agent`（manifest `contributionPoints: ["agents"]`）。两个子域：`agents/`（子代理定义）、`presets/`（上下文预设）。

## agents/*.json

实例（explore.json 摘要）：

```jsonc
{
  "name": "my-agent",
  "version": "1.0.0",
  "description": "一句话职责",
  "kind": "json",
  "visibility": "spawned",           // spawned=被主代理派生；顶层可切换者用 top
  "persona": "你是……（系统提示词，写清职责边界与输出形态）",
  "context": {
    "preset": "code",                // 引用 presets/<id>.json
    "params": { "skillsEnabled": false, "memoryEnabled": false }
  },
  "tools": { "allow": ["read", "glob", "grep"], "deny": [] },
  "loop": { "mode": "agentic", "maxTurns": 50, "oscillation": 5, "handoffPerMille": 800 },
  "approval": "never",
  "defaultModel": "",                // 空=跟随会话
  "spawn": [],
  "ledger": "own"
}
```

字段语义以 `melon-plugins/water-agent/src/` 的解析代码为准（本文件是速查，不是 schema 权威）。

## presets/*.json

上下文预设：定义该类代理运行时启用哪些能力面（skills/memory/工具面等），由 agents 的 `context.preset` 引用。实例见 `presets/code.json`。

## 模型要点

全贡献·无绑定·零默认：能力完全来自贡献（内建无特权路径）；同名遮蔽/禁用机制与 skills 同款（project > user > contributed）；不做按贡献者身份的差别对待（安装即信任）。

## 验证

贡献后经 contributionsChanged 重聚，Agent 切换器/面板应出现新条目；spawn 一个实例跑通最小任务。
