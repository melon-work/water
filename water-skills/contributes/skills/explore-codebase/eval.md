# explore-codebase 评测样例（欠触发回归）

- 用途：给定提示词，期望模型读 system `<available-skills>` 清单的 description 后首选 `skill_use{name="explore-codebase"}`。欠触发（under-trigger）是这类机制的主要失效模式——提示词刻意不出现技能名字面，模拟真实用户"说事不说机制"的表述。
- 消费方：真模型评测 harness（仿 test-tools/test_water_context_v2_ab.py 的 A/B 形态）；mock 关键词路由无评判力（取舍见 未公开的设计文档 §9 批3 注记）。
- 校验：src/eval_samples.rs 随插件 cargo test 静态校验（字段齐全 / 期望技能 ∈ builtin catalog / 提示词不含技能名字面 / 条数 2–3）。

## 样例 1

- 提示词：我刚接手这个项目，带我熟悉一下代码都放在哪儿、各自是干什么的
- 期望技能：explore-codebase
- 写法指引：「刚接手」「代码都放在哪儿」对位 description 的"系统性探索陌生代码区域"与"摸清结构"——新人视角最高频的探索诉求，无任何探索机制词。

## 样例 2

- 提示词：前人留下的这个模块我完全没碰过，帮我搞清楚它整体是怎么组织的
- 期望技能：explore-codebase
- 写法指引：「没碰过」承载"陌生"，「怎么组织」承载"结构"——间接表述（不出现"探索/熟悉"字样），检验 description 的语义同义命中。

## 样例 3

- 提示词：这块代码看不明白，你帮我捋捋里头都有啥、是怎么串起来的
- 期望技能：explore-codebase
- 写法指引：「看不明白」承载"陌生代码区域"，「捋捋」「怎么串起来」承载结构梳理与数据流理解——纯口语化压力用例，检验 description 对最不正式表述的触发下限。
