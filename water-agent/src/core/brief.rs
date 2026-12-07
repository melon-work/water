// ── 任务书（内部计划 M1）──
// task + 可选结构化 handoff → 子代理首条 user 消息。首条 user 入账一次（不借用
// definition.context.inlineSections——fork 后保持「父历史 → 新任务」时序，且不在每次
// context/build 重复合成）。有父会话时首行给「父会话：<id>」指针：子代理凭它按需
// 查阅父会话此前的讨论与调查（session_read 可读任意会话；工具面无会话工具的
// 子代理用不上，也无害）。

use serde_json::Value;

/// 首条任务消息（渲染后全文）长度上限（字符）。目的：这条消息每次调用都占子会话
/// 窗口，超限报错是对模型的纠错反馈；放任进入上下文的话，压缩可能把任务书本身
/// 摘要掉而无人察觉。上限针对任务书正文（task + handoff）而非只针对 handoff——
/// task 不设限时内容可以整体搬进去，只限 handoff 不服务目的；系统加的指针行不计入。工程备选值：本机实测 29 次派发的任务书
/// 最大 1276 字符，留十倍余量。
pub const BRIEF_CAP: usize = 16_000;

/// 父会话指针行前缀（M1 起首条消息首行「父会话：<id>」）。M3 续作据此判别子会话
/// 建档年代：M1 之前的子会话首条消息恒为「# 任务」开头、档上 model 是全局默认（不可信）
pub const PARENT_POINTER_PREFIX: &str = "父会话：";
/// 任务标题行（首跑与续作的新任务同款）
const TASK_TITLE: &str = "# 任务";
/// fork 接缝声明（M2）：fork 子会话的消息轨开头是父会话的历史快照
pub const FORK_SEAM: &str =
    "> 以上是父会话的历史快照，只作背景。你的角色以当前 system 为准，不要接着上面的对话往下说，只执行下面的任务。";

/// handoff 字段名（渲染顺序）——task.json 的 parametersSchema 与此同源，漂移由单测守住
pub const HANDOFF_FIELDS: [&str; 5] = ["decisions", "files", "evidence", "constraints", "acceptance"];
const HANDOFF_TITLES: [&str; 5] = ["已确认决策", "相关文件", "调查证据", "约束", "验收标准"];
/// handoff.files[] 条目字段名
pub const HANDOFF_FILE_FIELDS: [&str; 2] = ["path", "note"];

/// 结构化交接：已确认决策 / 相关文件 / 调查证据 / 约束 / 验收标准。
/// 不替代 task（task 仍是任务目标）；不承载 role、工具权限或 system 覆盖。
/// Serialize（camelCase）供调度层把已解析的任务书经 agents/execute 下发执行端——
/// wire 字段与 task.json parametersSchema 同源（Execute 端 TaskBrief::parse 原样收回）
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Handoff {
    pub decisions: Vec<String>,
    pub files: Vec<HandoffFile>,
    pub evidence: Vec<String>,
    pub constraints: Vec<String>,
    pub acceptance: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HandoffFile {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// 非空字符串条目（trim 后非空白）
fn non_blank(v: &Value, label: &str) -> Result<String, String> {
    v.as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .ok_or_else(|| format!("{label} 必须是非空字符串"))
}

/// 字符串数组字段（缺省/null → 空；元素须非空白）
fn string_list(obj: &serde_json::Map<String, Value>, key: &str) -> Result<Vec<String>, String> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .enumerate()
            .map(|(i, v)| non_blank(v, &format!("handoff.{key}[{i}]")))
            .collect(),
        Some(_) => Err(format!("handoff.{key} 必须是字符串数组")),
    }
}

fn file_list(obj: &serde_json::Map<String, Value>) -> Result<Vec<HandoffFile>, String> {
    match obj.get("files") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let label = format!("handoff.files[{i}]");
                let item = v.as_object().ok_or_else(|| format!("{label} 必须是对象（path 必填，note 可选）"))?;
                for key in item.keys() {
                    if !HANDOFF_FILE_FIELDS.contains(&key.as_str()) {
                        return Err(format!("{label} 含未知字段「{key}」——可用字段：path、note"));
                    }
                }
                let path = non_blank(item.get("path").unwrap_or(&Value::Null), &format!("{label}.path"))?;
                let note = match item.get("note") {
                    None | Some(Value::Null) => None,
                    Some(n) => Some(non_blank(n, &format!("{label}.note"))?),
                };
                Ok(HandoffFile { path, note })
            })
            .collect(),
        Some(_) => Err("handoff.files 必须是数组".into()),
    }
}

impl Handoff {
    /// 严格解析：未知字段、类型错误、空白条目、整份为空均报错（中文纠错提示）。
    /// 严格校验只作用于 handoff 内部——顶层 type/task/background 维持宽松口径
    pub fn from_value(v: &Value) -> Result<Handoff, String> {
        let obj = v.as_object().ok_or("handoff 必须是对象（可用字段：decisions、files、evidence、constraints、acceptance）")?;
        for key in obj.keys() {
            if !HANDOFF_FIELDS.contains(&key.as_str()) {
                return Err(format!(
                    "handoff 含未知字段「{key}」——可用字段：decisions、files、evidence、constraints、acceptance"
                ));
            }
        }
        let h = Handoff {
            decisions: string_list(obj, "decisions")?,
            files: file_list(obj)?,
            evidence: string_list(obj, "evidence")?,
            constraints: string_list(obj, "constraints")?,
            acceptance: string_list(obj, "acceptance")?,
        };
        if h.is_empty() {
            return Err("handoff 不能为空——至少提供一项（decisions、files、evidence、constraints、acceptance）".into());
        }
        Ok(h)
    }

    pub fn is_empty(&self) -> bool {
        self.decisions.is_empty()
            && self.files.is_empty()
            && self.evidence.is_empty()
            && self.constraints.is_empty()
            && self.acceptance.is_empty()
    }

    /// 渲染分组（标题, 行）——按 HANDOFF_FIELDS 顺序，空组省略
    fn sections(&self) -> Vec<(&'static str, Vec<String>)> {
        let files = self
            .files
            .iter()
            .map(|f| match &f.note {
                Some(note) => format!("`{}`：{}", f.path, note),
                None => format!("`{}`", f.path),
            })
            .collect::<Vec<_>>();
        [
            (HANDOFF_TITLES[0], self.decisions.clone()),
            (HANDOFF_TITLES[1], files),
            (HANDOFF_TITLES[2], self.evidence.clone()),
            (HANDOFF_TITLES[3], self.constraints.clone()),
            (HANDOFF_TITLES[4], self.acceptance.clone()),
        ]
        .into_iter()
        .filter(|(_, lines)| !lines.is_empty())
        .collect()
    }
}

/// 任务书：task（必填目标）+ 可选 handoff
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskBrief {
    pub task: String,
    pub handoff: Option<Handoff>,
}

impl TaskBrief {
    pub fn task_only(task: impl Into<String>) -> Self {
        Self { task: task.into(), handoff: None }
    }

    /// wire 载荷（agents/execute 的 task/handoff 参数）：与 parse 同构——执行端
    /// `TaskBrief::parse(&params)` 原样收回，两端单一事实源
    pub fn to_wire(&self) -> serde_json::Value {
        match &self.handoff {
            Some(h) => serde_json::json!({ "task": self.task, "handoff": h }),
            None => serde_json::json!({ "task": self.task }),
        }
    }

    /// 从工具/调用参数解析：task 必填非空；handoff 键存在且非 null 时严格校验
    pub fn parse(args: &Value) -> Result<TaskBrief, String> {
        let task = args["task"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or("缺少 task 参数。请给出具体子任务描述（目标区域/文件范围）。")?;
        let handoff = match args.get("handoff") {
            None | Some(Value::Null) => None,
            Some(v) => Some(Handoff::from_value(v)?),
        };
        Ok(TaskBrief { task: task.to_string(), handoff })
    }

    /// 任务书正文（不含指针行与「# 任务」标题）：task + handoff 各组。
    /// kind:plugin 的回调拿到的是它——插件自带循环，不该被塞进 water 的标题格式；
    /// 无 handoff 时即 task 原文（与此前回调契约逐字一致）。
    /// 长度上限针对正文：指针行是系统加的，不计入
    pub fn body(&self) -> Result<String, String> {
        let mut lines: Vec<String> = self.task.trim().lines().map(String::from).collect();
        if let Some(h) = &self.handoff {
            for (title, items) in h.sections() {
                lines.push(String::new());
                lines.push(format!("## {title}"));
                lines.extend(items.into_iter().map(|item| format!("- {item}")));
            }
        }
        let body = lines.join("\n");
        let n = body.chars().count();
        if n > BRIEF_CAP {
            return Err(format!(
                "任务书过长（{n} 字符，上限 {BRIEF_CAP}）——请精简 task 与 handoff，只保留子代理完成任务必需的决策、证据与验收标准"
            ));
        }
        Ok(body)
    }

    /// 渲染为首条 user 消息。
    /// parent_session=真实父会话 id 时首行给指针；None 不带（瞬态父会话、
    /// 父会话在 session 侧不存在、或 kind:plugin 回调）
    pub fn render(&self, parent_session: Option<&str>) -> Result<String, String> {
        let body = self.body()?;
        Ok(match parent_session.filter(|s| !s.is_empty()) {
            Some(sid) => format!("{PARENT_POINTER_PREFIX}{sid}\n\n{TASK_TITLE}\n{body}"),
            None => format!("{TASK_TITLE}\n{body}"),
        })
    }

    /// fork 派生且确有历史被复制时的首条 user 消息（内部计划 M2 接缝声明）：
    /// 指针行之后、任务之前插一段声明。复制来的是父级口吻的完整往来，不声明会让子代理
    /// 接着父级的对话往下说。指针行保留——本轮（在途 turn）的调查不在快照里，有会话
    /// 工具的子代理凭它按需查阅。没有历史被复制时调用方走 render（与 isolated 逐字一致）
    pub fn render_forked(&self, parent_session: Option<&str>) -> Result<String, String> {
        let body = self.body()?;
        Ok(match parent_session.filter(|s| !s.is_empty()) {
            Some(sid) => format!("{PARENT_POINTER_PREFIX}{sid}\n\n{FORK_SEAM}\n\n{TASK_TITLE}\n{body}"),
            None => format!("{FORK_SEAM}\n\n{TASK_TITLE}\n{body}"),
        })
    }

    /// 子会话首条消息是否带父会话指针（= M1 起建档，档上 model 即实际执行模型）。
    /// 续作模型的判别依据，与 render 同源
    pub fn has_parent_pointer(first_message: &str) -> bool {
        first_message.starts_with(PARENT_POINTER_PREFIX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_handoff() -> Value {
        json!({
            "decisions": ["沿用现有 refresh token 流程"],
            "files": [{ "path": "src/auth/session.rs", "note": "刷新入口" }, { "path": "src/lib.rs" }],
            "evidence": ["现有 401 重试只执行一次"],
            "constraints": ["不改变公开 RPC 契约"],
            "acceptance": ["过期 token 能刷新并重试原请求", "补充测试"]
        })
    }

    #[test]
    fn parse_accepts_task_only_and_ignores_unknown_top_level() {
        // 顶层维持宽松口径：未知字段不拒绝（旧行为）
        let b = TaskBrief::parse(&json!({"task": "  做点事  ", "background": true, "whatever": 1})).unwrap();
        assert_eq!(b, TaskBrief::task_only("做点事"));
        // handoff: null 等同未传
        assert_eq!(TaskBrief::parse(&json!({"task": "t", "handoff": null})).unwrap(), TaskBrief::task_only("t"));
        // task 缺失/空白拒绝
        assert!(TaskBrief::parse(&json!({})).unwrap_err().contains("缺少 task"));
        assert!(TaskBrief::parse(&json!({"task": "   "})).unwrap_err().contains("缺少 task"));
    }

    #[test]
    fn parse_full_handoff_and_render_in_order() {
        let b = TaskBrief::parse(&json!({"task": "实现登录超时后的会话刷新", "handoff": sample_handoff()})).unwrap();
        assert_eq!(b.handoff.as_ref().unwrap().files.len(), 2);
        let s = b.render(Some("parent-1")).unwrap();
        assert_eq!(
            s,
            vec![
                "父会话：parent-1",
                "",
                "# 任务",
                "实现登录超时后的会话刷新",
                "",
                "## 已确认决策",
                "- 沿用现有 refresh token 流程",
                "",
                "## 相关文件",
                "- `src/auth/session.rs`：刷新入口",
                "- `src/lib.rs`",
                "",
                "## 调查证据",
                "- 现有 401 重试只执行一次",
                "",
                "## 约束",
                "- 不改变公开 RPC 契约",
                "",
                "## 验收标准",
                "- 过期 token 能刷新并重试原请求",
                "- 补充测试",
            ]
            .join("\n")
        );
    }

    #[test]
    fn render_without_parent_pointer_matches_legacy_shape() {
        // 无 handoff、无指针：与升级前 `# 任务\n{task}` 逐字一致（trim 后）
        let s = TaskBrief::task_only("  做点事  ").render(None).unwrap();
        assert_eq!(s, "# 任务\n做点事");
        // 指针行只在给出父会话时出现；空串视为没有
        assert_eq!(TaskBrief::task_only("t").render(Some("")).unwrap(), "# 任务\nt");
        assert_eq!(TaskBrief::task_only("t").render(None).unwrap(), "# 任务\nt");
    }

    #[test]
    fn render_omits_empty_groups() {
        let b = TaskBrief::parse(&json!({"task": "t", "handoff": {"decisions": [], "acceptance": ["一条"]}})).unwrap();
        assert_eq!(b.render(None).unwrap(), "# 任务\nt\n\n## 验收标准\n- 一条");
    }

    #[test]
    fn body_matches_legacy_plugin_contract_and_appends_handoff() {
        // 无 handoff：即 task 原文（kind:plugin 回调契约不变）
        assert_eq!(TaskBrief::task_only("插件任务全文").body().unwrap(), "插件任务全文");
        // 有 handoff：task + 各组，不带标题行与指针
        let b = TaskBrief::parse(&json!({"task": "实现刷新", "handoff": {"acceptance": ["补测试"]}})).unwrap();
        assert_eq!(b.body().unwrap(), "实现刷新\n\n## 验收标准\n- 补测试");
        // render = 可选指针 + 标题 + 正文
        assert_eq!(b.render(None).unwrap(), "# 任务\n实现刷新\n\n## 验收标准\n- 补测试");
        assert_eq!(b.render(Some("p")).unwrap(), "父会话：p\n\n# 任务\n实现刷新\n\n## 验收标准\n- 补测试");
        assert!(TaskBrief::task_only("x".repeat(BRIEF_CAP + 1)).body().is_err(), "上限同样约束正文");
    }

    #[test]
    fn multiline_task_keeps_lines() {
        // task 自带换行：按行拼接，空行保留
        let b = TaskBrief::task_only("第一行\n\n第三行");
        assert_eq!(b.render(None).unwrap(), "# 任务\n第一行\n\n第三行");
    }

    #[test]
    fn handoff_validation_errors() {
        let parse = |h: Value| TaskBrief::parse(&json!({"task": "t", "handoff": h}));
        // 非对象
        assert!(parse(json!("x")).unwrap_err().contains("handoff 必须是对象"));
        // 未知字段
        assert!(parse(json!({"role": "reviewer"})).unwrap_err().contains("未知字段「role」"));
        // 类型错误
        assert!(parse(json!({"decisions": "不是数组"})).unwrap_err().contains("handoff.decisions 必须是字符串数组"));
        assert!(parse(json!({"decisions": [1]})).unwrap_err().contains("handoff.decisions[0] 必须是非空字符串"));
        // 空白条目
        assert!(parse(json!({"evidence": ["  "]})).unwrap_err().contains("handoff.evidence[0] 必须是非空字符串"));
        // files 形状
        assert!(parse(json!({"files": "x"})).unwrap_err().contains("handoff.files 必须是数组"));
        assert!(parse(json!({"files": ["x"]})).unwrap_err().contains("handoff.files[0] 必须是对象"));
        assert!(parse(json!({"files": [{ "note": "n" }]})).unwrap_err().contains("handoff.files[0].path 必须是非空字符串"));
        assert!(parse(json!({"files": [{ "path": "p", "role": "x" }]})).unwrap_err().contains("handoff.files[0] 含未知字段「role」"));
        assert!(parse(json!({"files": [{ "path": "p", "note": " " }]})).unwrap_err().contains("handoff.files[0].note 必须是非空字符串"));
        // 整份为空
        assert!(parse(json!({})).unwrap_err().contains("handoff 不能为空"));
        assert!(parse(json!({"decisions": [], "files": []})).unwrap_err().contains("handoff 不能为空"));
        // 空条目数组合法（组省略）；note 为 null 合法
        let ok = TaskBrief::parse(&json!({"task": "t", "handoff": {"files": [{ "path": "p", "note": null }], "decisions": []}})).unwrap();
        assert_eq!(ok.render(None).unwrap(), "# 任务\nt\n\n## 相关文件\n- `p`");
    }

    #[test]
    fn brief_cap_applies_to_body_not_pointer() {
        // 上限针对任务书正文（task + handoff），超限报错不截断
        let at_cap = TaskBrief::task_only("字".repeat(BRIEF_CAP)).render(None).unwrap();
        assert_eq!(at_cap, format!("# 任务\n{}", "字".repeat(BRIEF_CAP)));
        let over = TaskBrief::task_only("字".repeat(BRIEF_CAP + 1)).render(None).unwrap_err();
        assert!(over.contains("任务书过长") && over.contains(&BRIEF_CAP.to_string()), "{over}");
        // 指针行与标题是系统加的，不计入上限：正文刚好到顶时带指针仍通过
        let with_ptr = TaskBrief::task_only("字".repeat(BRIEF_CAP)).render(Some("p")).unwrap();
        assert!(with_ptr.starts_with("父会话：p\n\n# 任务\n"));
        // handoff 计入正文
        let h = TaskBrief::parse(&json!({"task": "字".repeat(BRIEF_CAP), "handoff": {"acceptance": ["一条"]}})).unwrap();
        assert!(h.render(None).unwrap_err().contains("任务书过长"));
        // 只传 task 同样受限（此前无上限）
        assert!(TaskBrief::task_only("x".repeat(BRIEF_CAP + 10)).render(None).is_err());
    }

    /// 漂移守卫：task.json 的 handoff 参数 schema 与本模块字段同源
    #[test]
    fn task_json_handoff_schema_matches_struct() {
        let raw = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/contributes/tools/task.json")).unwrap();
        let schema: Value = serde_json::from_str(&raw).unwrap();
        let handoff = &schema["parametersSchema"]["properties"]["handoff"];
        let mut props: Vec<&str> = handoff["properties"].as_object().unwrap().keys().map(String::as_str).collect();
        props.sort_unstable();
        let mut expect = HANDOFF_FIELDS.to_vec();
        expect.sort_unstable();
        assert_eq!(props, expect, "task.json handoff 属性须与 Handoff 字段一致");
        let mut file_props: Vec<&str> = handoff["properties"]["files"]["items"]["properties"]
            .as_object().unwrap().keys().map(String::as_str).collect();
        file_props.sort_unstable();
        let mut file_expect = HANDOFF_FILE_FIELDS.to_vec();
        file_expect.sort_unstable();
        assert_eq!(file_props, file_expect, "task.json handoff.files 条目属性须与 HandoffFile 字段一致");
    }

    /// M2 fork 接缝声明：指针行 → 声明 → 任务；isolated 形态（render）逐字不变
    #[test]
    fn fork_seam_rendering() {
        let b = TaskBrief::task_only("实现方案");
        assert_eq!(
            b.render_forked(Some("s1")).unwrap(),
            format!("父会话：s1\n\n{FORK_SEAM}\n\n# 任务\n实现方案")
        );
        assert_eq!(b.render_forked(None).unwrap(), format!("{FORK_SEAM}\n\n# 任务\n实现方案"));
        assert_eq!(b.render(Some("s1")).unwrap(), "父会话：s1\n\n# 任务\n实现方案", "isolated 形态不变");
        // fork 首条消息同样以指针行开头——续作的模型年代判别照常成立
        assert!(TaskBrief::has_parent_pointer(b.render_forked(Some("s1")).unwrap().as_str()));
        // 长度上限同样把关
        assert!(TaskBrief::task_only("x".repeat(BRIEF_CAP + 10)).render_forked(Some("s1")).is_err());
    }

    /// 漂移守卫：task.json 的 contextMode 枚举与模式词表同源
    #[test]
    fn task_json_context_mode_enum_matches_registry() {
        let raw = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/contributes/tools/task.json")).unwrap();
        let schema: Value = serde_json::from_str(&raw).unwrap();
        let modes: Vec<&str> = schema["parametersSchema"]["properties"]["contextMode"]["enum"]
            .as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
        assert_eq!(modes, crate::core::agent_registry::CONTEXT_MODES.to_vec(), "task.json contextMode 枚举须与词表一致");
    }
}
