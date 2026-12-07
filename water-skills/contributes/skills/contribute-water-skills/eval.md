# contribute-water-skills 评测样例（欠触发回归）

- 用途：给定提示词，期望模型读 system `<available-skills>` 清单的 description 后首选 `skill_use{name="contribute-water-skills"}`。欠触发（under-trigger）是这类机制的主要失效模式——提示词刻意不出现技能名字面，模拟真实用户"说事不说机制"的表述。
- 消费方：真模型评测 harness（仿 test-tools/test_water_context_v2_ab.py 的 A/B 形态）；mock 关键词路由无评判力（取舍见 未公开的设计文档 §9 批3 注记）。
- 校验：src/eval_samples.rs 随插件 cargo test 静态校验（字段齐全 / 期望技能 ∈ builtin catalog / 提示词不含技能名字面 / 条数 2–3）。

## 样例 1

- 提示词：我想给 water 加一个自己的技能，让 AI 以后遇到某类任务能自动按我写的步骤来，这个文件该怎么写
- 期望技能：contribute-water-skills
- 写法指引：「加一个自己的技能」「这个文件该怎么写」对位 description 的"如何编写并向 water 贡献 AI 技能"——用户只说目标、不说机制名，检验"贡献技能"语义的直接命中。

## 样例 2

- 提示词：我们的插件想随包带几个技能出去，目录怎么放、清单里要声明什么才不会被跳过
- 期望技能：contribute-water-skills
- 写法指引：「随包带几个技能」「目录怎么放」「清单里要声明什么」承载"树形条目结构"与 manifest 的 `contributionDir`——插件作者视角的表述，不出现"贡献"或"SKILL.md"字样。

## 样例 3

- 提示词：我写了个技能可是 water 的技能列表里一直没出现它，是我哪里写错了吗
- 期望技能：contribute-water-skills
- 写法指引：「技能列表里一直没出现」承载"name 必须等于目录名，否则条目被跳过"与"非 UTF-8 会被跳过"——故障排查式表述，检验 description 对避坑诉求的覆盖。
