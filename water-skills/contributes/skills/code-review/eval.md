# code-review 评测样例（欠触发回归）

- 用途：给定提示词，期望模型读 system `<available-skills>` 清单的 description 后首选 `skill_use{name="code-review"}`。欠触发（under-trigger）是这类机制的主要失效模式——提示词刻意不出现技能名字面，模拟真实用户"说事不说机制"的表述。
- 消费方：真模型评测 harness（仿 test-tools/test_water_context_v2_ab.py 的 A/B 形态）；mock 关键词路由无评判力（取舍见 未公开的设计文档 §9 批3 注记）。
- 校验：src/eval_samples.rs 随插件 cargo test 静态校验（字段齐全 / 期望技能 ∈ builtin catalog / 提示词不含技能名字面 / 条数 2–3）。

## 样例 1

- 提示词：帮我看看这次改动有没有什么问题
- 期望技能：code-review
- 写法指引：「改动」+「有没有问题」直接对位 description 的"审查代码变更"与"正确性/风险"评估语义——最直白的欠触发表述，用户只交代事实与诉求，不提任何审查机制词。

## 样例 2

- 提示词：这个分支合进主干之前，帮我把把关
- 期望技能：code-review
- 写法指引：「把把关」是"审查"的口语同义承载；「合进主干之前」隐含变更面已存在（git diff 改动面场景）——检验 description 对间接审查诉求的泛化命中。

## 样例 3

- 提示词：我昨晚改了好几个文件，怕把别的地方弄坏了，帮我过一遍
- 期望技能：code-review
- 写法指引：「改了好几个文件」承载"改动面/逐文件评估"，「弄坏了」承载"正确性/风险"——长尾口语化表述（含口语赘词），检验 description 对低正式度输入的触发泛化能力。
