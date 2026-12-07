---
name: contribute-water-skills
description: 如何编写并向 water 贡献 AI 技能——SKILL.md frontmatter 规范、树形条目结构、description 召回写法、遮蔽/禁用/复制三机制
---

# 向 water 贡献技能（skills 域）

本域 owner 是 `#water-skills`（manifest `contributionPoints` 声明）。任何 Running 状态插件（含 plugin-static）把技能放进自己贡献目录即被吸收，安装即信任、无白名单。

## 条目结构（树形条目）

```
<插件>/contributes/skills/<skill-id>/
├── SKILL.md          # 必须在根；frontmatter + 正文
└── <任意附件>        # 可选：模板/参考文件，随条目一起供给
```

manifest 需声明 `"contributionDir": "./contributes"`。

## SKILL.md 规范

```markdown
---
name: my-skill
description: 一句话说清"什么任务该用我"（召回依据）
---

# 标题

正文 = 自包含操作手册：步骤 / 最小速查 / 避坑。
```

- `name` 必填且必须等于目录名主干，否则条目被跳过（warn）
- `description` 是召回的灵魂：catalog 段只进 name+description（全段约 1500 字符预算，超限整体降级为只列名）。写成触发语义（"添加外部插件/写 manifest 时使用"），不要写成内容摘要
- 正文不进 system prompt，由 skill_use 按需加载——可以写长，但必须**自包含**（不能"见第 3 章"），需要详细参考时指明文件路径让 AI 用 read 读取
- 非 UTF-8 文件会使整条目被跳过

## 查找与优先级

加载链：project `.water/skills/` > user `data/skills/` > contributed。同名高优先级胜出，败者标 shadowed_by。按名可禁用（`skills/disable`，落 #core-config）。

## 验证

写完后重启或触发重聚（plugin/stateChanged / contributionsChanged 后 10s 内），water 的 `<available-skills>` 目录段应出现新条目；`skill_use {name}` 能取到全文。
