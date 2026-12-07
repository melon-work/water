---
name: contribute-water-tools
description: 如何编写并向 water 贡献静态 AI 工具——tools/*.json 的 parametersSchema 与 risk 声明、集中执行器约束、派生工具不持锁
---

# 向 water 贡献静态工具（tools 域）

本域 owner 是 `#water-tools`。静态工具 = 一份 json 声明（名称/参数 schema/风险等级），执行走 water-tools 集中执行器——**贡献者不写执行代码**，声明的工具名必须落在执行器已实现的内建能力面（read/glob/grep/bash/edit/git 等）。

## tools/*.json（单文件条目）

实例（grep.json）：

```jsonc
{
  "name": "my-search",
  "description": "一句话说清参数语义与返回形态（AI 依此决定怎么调用）",
  "parametersSchema": {
    "type": "object",
    "properties": {
      "query": { "type": "string", "description": "……" },
      "include": { "type": "string", "description": "可选 glob 过滤" }
    },
    "required": ["query"]
  },
  "risk": { "level": "a", "refineable": true },
  "version": "0.1.0"
}
```

## 要点

- `risk.level`：`a` 只读 / `b` 可逆写 / `c` 不可逆——**从严不从宽声明**（a 宽 c 严：报低不拦人、报高吓退人，报错等级会扭曲审批行为）
- `parametersSchema` 是标准 JSON Schema；description 写"参数语义+默认行为"（如"regex=true 时按正则解释"），AI 只看这些文字
- manifest 需 `"contributionDir": "./contributes"`，文件放 `contributes/tools/<id>.json`
- 派生工具不持写锁（同锁竞争由执行器串行化）；想收窄内建工具的参数面（做安全变体）是常见用法

## 验证

贡献后 water 工具目录应出现新工具；会话中实际调用一次验证 schema 描述与真实行为一致。
