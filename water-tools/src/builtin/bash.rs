// ── bash 工具：#core-terminal PTY 桥（owner=#water-tools；onData 增量转 onToolDelta）──
// 迁自 water-agent src/tools/bash.rs。

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::protocol::{Effect, Risk, TermEvent, ToolOutput};
use crate::registry::{Tool, ToolContext, ToolSpec};
use crate::rpc::call_plugin_rpc;

pub struct BashTool;

const DEFAULT_TIMEOUT_SECS: u64 = 120;

/// 命令包装：cmd.exe /c（Windows）/ bash -c（Unix）
pub fn shell_wrap(command: &str) -> (String, Vec<String>) {
    if cfg!(windows) {
        ("cmd.exe".into(), vec!["/c".into(), command.into()])
    } else {
        ("bash".into(), vec!["-c".into(), command.into()])
    }
}

/// bash 工具实际 shell 的提示词描述（系统提示注入用；与 shell_wrap 同源，防漂移）
pub fn shell_description() -> &'static str {
    if cfg!(windows) {
        "Windows（bash 工具经 cmd.exe /c 执行，命令需用 cmd 语法）"
    } else {
        "Unix（bash 工具经 bash -c 执行）"
    }
}

/// 输出缓冲：UTF-8 lossy；超上限丢头部（尾部是最新输出，错误信息常在尾部）。
/// P0：丢头字节收集进 drained（完整流 = 已取走 drained + 当前环——供溢出落盘
/// 重建完整输出）；同时累计 total_seen/newlines/last_byte 供截断注记的行数坐标。
pub(crate) struct OutputBuffer {
    buf: Vec<u8>,
    cap: usize,
    truncated: bool,
    drained: Vec<u8>,
    total_seen: u64,
    newlines: u64,
    last_byte: Option<u8>,
}

pub struct FinishedOutput {
    pub text: String,
    pub truncated: bool,
}

impl OutputBuffer {
    pub fn new(cap: usize) -> Self {
        Self {
            buf: Vec::new(),
            cap,
            truncated: false,
            drained: Vec::new(),
            total_seen: 0,
            newlines: 0,
            last_byte: None,
        }
    }

    pub fn push(&mut self, data: &[u8]) {
        self.total_seen += data.len() as u64;
        self.newlines += data.iter().filter(|&&b| b == b'\n').count() as u64;
        if let Some(&b) = data.last() {
            self.last_byte = Some(b);
        }
        self.buf.extend_from_slice(data);
        if self.buf.len() > self.cap {
            let overflow = self.buf.len() - self.cap;
            self.drained.extend_from_slice(&self.buf[..overflow]);
            self.buf.drain(..overflow);
            self.truncated = true;
        }
    }

    /// 取走累积的丢头字节（溢出落盘用；取后清零）
    pub fn take_drained(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.drained)
    }

    /// 完整输出总行数（含末尾无换行的半行；空输出为 0）
    pub fn total_line_count(&self) -> u64 {
        if self.total_seen == 0 {
            return 0;
        }
        match self.last_byte {
            Some(b'\n') => self.newlines,
            _ => self.newlines + 1,
        }
    }

    pub fn total_seen(&self) -> u64 {
        self.total_seen
    }

    /// 后台游标读：total_seen 是单调游标，丢头只影响可读起点，不回退 next。
    pub(crate) fn read_from(&self, from: u64) -> (String, u64) {
        let next = self.total_seen;
        let dropped = self.dropped();
        let start = from.max(dropped).min(next);
        let rel = (start - dropped) as usize;
        (String::from_utf8_lossy(&self.buf[rel..]).to_string(), next)
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.total_seen.saturating_sub(self.buf.len() as u64)
    }

    pub(crate) fn buf_len(&self) -> usize {
        self.buf.len()
    }

    /// 重启后仅恢复记录与最终游标，不伪造已丢失的环形输出。
    pub(crate) fn at_cursor(cap: usize, cursor: u64) -> Self {
        let mut out = Self::new(cap);
        out.total_seen = cursor;
        out.truncated = cursor > 0;
        out
    }

    #[cfg(test)]
    pub(crate) fn buf_bytes(&self) -> Vec<u8> {
        self.buf.clone()
    }

    pub fn finish(self) -> FinishedOutput {
        let text = String::from_utf8_lossy(&self.buf).to_string();
        FinishedOutput {
            text,
            truncated: self.truncated,
        }
    }
}

/// 溢出落盘流（P0）：环形丢头字节 + 收尾环内容经 session/attachment/append
/// 流式写入会话附件；无会话（如脱会话调用）或单会话总量超限（capped）时
/// 降级——不再落盘，截断注记退回无路径形态。
pub(crate) struct SpillStream {
    session_id: Option<String>,
    name: String,
    buf: String,
    path: Option<String>,
    disabled: bool,
}

const SPILL_FLUSH_BYTES: usize = 64 * 1024;

impl SpillStream {
    pub(crate) fn new(session_id: Option<&str>, name: String) -> Self {
        Self {
            session_id: session_id.map(str::to_string),
            name,
            buf: String::new(),
            path: None,
            disabled: session_id.is_none(),
        }
    }

    pub(crate) fn restored(session_id: Option<&str>, name: String, path: Option<String>) -> Self {
        Self {
            session_id: session_id.map(str::to_string),
            name,
            buf: String::new(),
            path,
            disabled: true,
        }
    }

    pub(crate) fn path(&self) -> Option<String> {
        self.path.clone()
    }

    pub(crate) fn push(&mut self, data: &[u8]) {
        if self.disabled {
            return;
        }
        self.buf.push_str(&String::from_utf8_lossy(data));
    }

    /// 攒批超 64KB 或 force（收尾）时经 attachment/append 落盘；
    /// capped/失败 → 永久降级（后续 push 静默丢弃）
    pub(crate) async fn flush(&mut self, state: &std::sync::Arc<crate::State>, force: bool) {
        if self.disabled || self.buf.is_empty() {
            return;
        }
        if !force && self.buf.len() < SPILL_FLUSH_BYTES {
            return;
        }
        let Some(sid) = self.session_id.clone() else {
            self.disabled = true;
            return;
        };
        match call_plugin_rpc(
            state,
            "#water-session",
            "session/attachment/append",
            json!({ "sessionId": sid, "name": self.name, "chunk": self.buf }),
            30,
        )
        .await
        {
            Ok(v) => {
                if v["capped"].as_bool().unwrap_or(false) {
                    self.disabled = true;
                } else if let Some(p) = v["path"].as_str() {
                    self.path = Some(p.to_string());
                }
            }
            Err(_) => self.disabled = true,
        }
        self.buf.clear();
    }

    /// 收尾：drained 尾批 + 环内容一次写入（完整流 = 已 flush + 本次）
    pub(crate) async fn finish(
        &mut self,
        state: &std::sync::Arc<crate::State>,
        drained: Vec<u8>,
        tail: &str,
    ) {
        if !self.disabled {
            self.push(&drained);
            self.buf.push_str(tail);
        }
        self.flush(state, true).await;
    }

    /// 截断注记（完整输出行数坐标 + 导航路径）；未溢出返回空串
    fn note(
        &self,
        truncated: bool,
        total_lines: u64,
        total_bytes: u64,
        tail_lines: usize,
    ) -> String {
        if !truncated {
            return String::new();
        }
        let start = total_lines.saturating_sub(tail_lines as u64) + 1;
        match (&self.path, self.disabled) {
            (Some(p), _) => format!(
                "\n[输出超限：完整输出 {total_lines} 行 {total_bytes} 字节已保存：{p}；以下为末尾 {tail_lines} 行（约第 {start}-{total_lines} 行）。定位：grep <关键词> \"{p}\" 拿行号，read \"{p}\" offset=<行号> limit=N 续读]"),
            (None, true) => "\n[输出超限：仅保留尾部输出（完整输出保存失败或达会话附件上限）]".into(),
            (None, false) => "\n[输出超限：仅保留尾部输出]".into(),
        }
    }
}

#[async_trait]
impl Tool for BashTool {
    fn name(&self) -> &str {
        "bash"
    }
    fn risk_level(&self) -> Risk {
        Risk::B
    }

    fn refine_risk(&self, args: &Value) -> Risk {
        // guard 侧独立重判（拆分审计）；此处保守：含高危关键词预升 C（展示用）
        let cmd = args["command"].as_str().unwrap_or("").to_lowercase();
        if cmd.contains("rm -rf") || cmd.contains("git push") || cmd.contains("sudo") {
            Risk::C
        } else {
            Risk::B
        }
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "bash".into(),
            effect: Effect::Mutating,
            description: "在工作区执行 shell 命令（cmd.exe /c 或 bash -c；120s 默认超时；长输出仅保留尾部（缺省 8KB），完整输出自动保存为会话附件并在注记中给出路径——用 grep <关键词> <路径> 定位行号、read <路径> offset=<行号> 续读；background:true 转后台立即返回 jobId；foregroundWaitSecs 软等待到期转后台而不 kill）".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "完整命令行" },
                    "timeoutSecs": { "type": "integer", "description": "从进程启动算硬超时（前台默认 120；后台显式值必须生效；超 30 分钟需审批）" },
                    "background": { "type": "boolean", "description": "后台执行（默认 false）：立即返回 jobId，不阻塞 turn；用 bash_output 取增量输出（记住返回的 next 游标）、bash_stop 终止" },
                    "foregroundWaitSecs": { "type": "integer", "minimum": 0, "description": "可选前台软等待秒数：到期复用原终端转后台并返回 running jobId，不 kill、不重复 create；timeoutSecs 硬超时继续有效" },
                    "resumeOnComplete": { "type": "boolean", "description": "后台任务完成通知是否请求 agent 恢复会话（缺省 false；仅随通知透传）" },
                },
                "required": ["command"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let command = args["command"].as_str().unwrap_or("");
        if command.is_empty() {
            return ToolOutput::err("缺少 command 参数。");
        }
        // 保留批2/3接口：原始 timeoutSecs 仍由 guard 对 >1800s 抬 C，后台分支不改写 args。
        let timeout_secs = args["timeoutSecs"]
            .as_u64()
            .unwrap_or(DEFAULT_TIMEOUT_SECS)
            .min(86400);
        let background = args["background"].as_bool().unwrap_or(false);
        let resume_on_complete = match args.get("resumeOnComplete") {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => return ToolOutput::err_invalid_input("resumeOnComplete 须为 boolean。"),
        };
        let foreground_wait_secs = match args.get("foregroundWaitSecs") {
            None => None,
            Some(v) => match v.as_u64() {
                Some(secs) => Some(secs.min(86400)),
                None => {
                    return ToolOutput::err_invalid_input(
                        "foregroundWaitSecs 须为 0..86400 的整数秒。",
                    )
                }
            },
        };

        // background / 可转后台的前台调用共享活跃准入预留；必须在 terminal/create 前完成。
        let mut reservation = if background || foreground_wait_secs.is_some() {
            match crate::builtin::background::reserve(&ctx.state) {
                Ok(r) => Some(r),
                Err(out) => return out,
            }
        } else {
            None
        };
        let (prog, prog_args) = shell_wrap(command);
        let process_started = tokio::time::Instant::now();

        let mut create_params = json!({
            "command": prog,
            "args": prog_args,
            "size": { "cols": 120, "rows": 30 },
        });
        if !ctx.root_path.is_empty() {
            create_params["cwd"] = json!(ctx.root_path);
        }
        let created = call_plugin_rpc(
            &ctx.state,
            "#core-terminal",
            "terminal/create",
            create_params,
            10,
        )
        .await;
        let term_id = match created {
            Ok(v) => v["sessionId"].as_str().unwrap_or("").to_string(),
            Err(e) => {
                return ToolOutput::err(format!(
                    "终端创建失败（{e}）。请重试；若持续失败检查 #core-terminal 插件。"
                ))
            }
        };
        if term_id.is_empty() {
            return ToolOutput::err("终端创建返回空 sessionId。");
        }
        let mut events = ctx.state.attach_terminal(&term_id).await;

        if background {
            let timeout_secs = args["timeoutSecs"]
                .as_u64()
                .map(|v| v.min(86400))
                .unwrap_or_else(|| {
                    ctx.state
                        .background_config
                        .read()
                        .unwrap()
                        .max_background_runtime_secs
                });
            let out = OutputBuffer::new(crate::builtin::background::BUF_CAP);
            let spill = SpillStream::new(
                ctx.session_id.as_deref(),
                format!("bash-{}.log", ctx.call_id),
            );
            return crate::builtin::background::launch(
                ctx,
                term_id,
                events,
                out,
                spill,
                process_started + std::time::Duration::from_secs(timeout_secs),
                resume_on_complete,
                reservation.take().expect("background reservation"),
            )
            .await;
        }

        let tail_cap = ctx.state.truncation.read().unwrap().bash_tail_bytes;
        let mut out = OutputBuffer::new(tail_cap);
        let mut spill = SpillStream::new(
            ctx.session_id.as_deref(),
            format!("bash-{}.log", ctx.call_id),
        );
        let mut exit_code: Option<i32> = None;
        let hard_deadline = process_started + std::time::Duration::from_secs(timeout_secs);
        let soft_deadline =
            foreground_wait_secs.map(|secs| process_started + std::time::Duration::from_secs(secs));

        loop {
            tokio::select! {
                _ = ctx.cancel.cancelled() => {
                    let _ = call_plugin_rpc(&ctx.state, "#core-terminal", "terminal/kill",
                        json!({ "sessionId": term_id }), 5).await;
                    ctx.state.close_terminal(&term_id).await;
                    return ToolOutput::err("命令已被用户取消（终端已 kill）。");
                }
                _ = tokio::time::sleep_until(soft_deadline.unwrap_or(hard_deadline)), if soft_deadline.is_some() => {
                    return crate::builtin::background::launch(
                        ctx, term_id, events, out, spill, hard_deadline, resume_on_complete,
                        reservation.take().expect("soft-wait reservation"),
                    ).await;
                }
                _ = tokio::time::sleep_until(hard_deadline) => {
                    // 同一 tick 到期时软等待优先：转后台后由原 hard deadline 执行硬超时。
                    if soft_deadline.map(|d| d <= tokio::time::Instant::now()).unwrap_or(false) {
                        return crate::builtin::background::launch(
                            ctx, term_id, events, out, spill, hard_deadline, resume_on_complete,
                            reservation.take().expect("soft-wait reservation"),
                        ).await;
                    }
                    let _ = call_plugin_rpc(&ctx.state, "#core-terminal", "terminal/kill",
                        json!({ "sessionId": term_id }), 5).await;
                    ctx.state.close_terminal(&term_id).await;
                    let drained = out.take_drained();
                    let finished = out.finish();
                    spill.finish(&ctx.state, drained, &finished.text).await;
                    return ToolOutput::err(format!(
                        "命令超时（{}s）已终止。已收集输出：\n{}\n请拆小任务、提高 timeoutSecs（超 30 分钟需审批）或改用 background:true 后台执行。",
                        timeout_secs, finished.text));
                }
                ev = events.recv() => {
                    match ev {
                        Some(TermEvent::Data(d)) => {
                            let seq = ctx.delta_seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                            crate::chain::emit_to_caller(&ctx.state, &ctx.caller, "tools/onToolDelta", json!({
                                "callId": ctx.call_id, "seq": seq, "kind": "output",
                                "text": String::from_utf8_lossy(&d),
                            })).await;
                            out.push(&d);
                            let drained = out.take_drained();
                            if !drained.is_empty() {
                                spill.push(&drained);
                                spill.flush(&ctx.state, false).await;
                            }
                        }
                        Some(TermEvent::Exit(code)) => { exit_code = Some(code); break; }
                        None => break,
                    }
                }
            }
        }
        ctx.state.close_terminal(&term_id).await;

        let total_lines = out.total_line_count();
        let total_bytes = out.total_seen();
        let drained = out.take_drained();
        let finished = out.finish();
        spill.finish(&ctx.state, drained, &finished.text).await;
        let code = exit_code.unwrap_or(-1);
        let tail_lines = finished.text.lines().count();
        let truncated_note = spill.note(finished.truncated, total_lines, total_bytes, tail_lines);
        if code == 0 {
            ToolOutput {
                content: format!("退出码 0。输出：\n{}{}", finished.text, truncated_note),
                is_error: false,
                summary: "bash ✓（0）".into(),
                truncated: finished.truncated,
                error_class: None,
                outcome: crate::protocol::ToolOutcome::Success,
                retry_policy: crate::protocol::RetryPolicy::allow_after_fix("success"),
                images: Vec::new(),
                meta: None,
                yld: None,
            }
        } else {
            let env_note = match code {
                127 => {
                    let missing = extract_missing_command(&finished.text);
                    format!(
                        "\n【环境缺失】命令不存在（exit 127{}）。优先考虑可用替代命令完成同一目标；\
                         无替代时向用户提出安装方案（需用户裁决），不得静默放弃或反复重试同一命令。",
                        missing.as_deref().map(|m| format!("：{m}")).unwrap_or_default())
                }
                126 => "\n【环境异常】命令存在但不可执行（exit 126，权限或架构不匹配）。检查执行权限或换用替代命令。".to_string(),
                _ => String::new(),
            };
            let base = format!(
                "退出码 {}。输出：\n{}{}{}\n命令失败，请根据输出修复后重试或换用替代命令。",
                code, finished.text, truncated_note, env_note
            );
            if code == 127 || code == 126 {
                ToolOutput::err_env(base)
            } else {
                ToolOutput {
                    content: base,
                    is_error: true,
                    summary: format!("bash ✗（{}）", code),
                    truncated: finished.truncated,
                    error_class: None,
                    outcome: crate::protocol::ToolOutcome::Failure,
                    retry_policy: crate::protocol::RetryPolicy::allow_after_fix("bashExitNonZero"),
                    images: Vec::new(),
                    meta: None,
                    yld: None,
                }
            }
        }
    }
}

/// 从 "xxx: command not found" 输出中提取缺失命令名（bash/zsh/busybox 常见格式：
/// "sh: 1: jq: command not found" / "make: foo: command not found"——命令名是
/// ": command not found" 前缀按 ':' 与空格切分的最后一段）
fn extract_missing_command(text: &str) -> Option<String> {
    // 取尾部若干行（错误在尾部），匹配 "<cmd>: command not found" / "command not found: <cmd>"
    let tail: Vec<&str> = text.lines().rev().take(10).collect();
    for line in tail {
        let l = line.trim();
        if let Some(idx) = l.find(": command not found") {
            let cmd = l[..idx]
                .rsplit(|c| c == ':' || c == ' ')
                .next()
                .unwrap_or("")
                .trim();
            if !cmd.is_empty() {
                return Some(cmd.to_string());
            }
        }
        if let Some(rest) = l.strip_prefix("command not found: ") {
            let cmd = rest.trim();
            if !cmd.is_empty() {
                return Some(cmd.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_buffer_utf8_and_truncation() {
        let mut buf = OutputBuffer::new(16);
        buf.push(b"hello ");
        buf.push("世界".as_bytes());
        let s = buf.finish();
        assert!(s.text.contains("hello"));
        assert!(s.text.contains("世界"));
    }

    #[test]
    fn output_buffer_truncates_head() {
        let mut buf = OutputBuffer::new(8);
        buf.push(b"0123456789abcdef"); // 16B 超过 8B 上限
        let s = buf.finish();
        assert!(s.truncated);
        assert!(s.text.len() <= 8 + 1);
    }

    /// P0 溢出落盘红线：完整流 = 已取走 drained（按序）+ 最终环——逐字节重建一致
    #[test]
    fn output_buffer_drained_plus_ring_reconstructs_full_stream() {
        let mut buf = OutputBuffer::new(8);
        let full = b"0123456789abcdefghij"; // 20B
        for b in full.chunks(3) {
            buf.push(b);
        }
        assert!(buf.truncated);
        let mut complete = Vec::new();
        let drained = buf.take_drained();
        // 二次取走为空（不重复计）——须在 finish 消费前断言
        assert!(buf.take_drained().is_empty());
        let finished = buf.finish();
        complete.extend_from_slice(&drained);
        complete.extend_from_slice(finished.text.as_bytes());
        assert_eq!(complete, full);
    }

    /// 行数坐标：换行计数 + 末尾无换行的半行计 1；空输出 0
    #[test]
    fn output_buffer_line_count_semantics() {
        let mut buf = OutputBuffer::new(1024);
        assert_eq!(buf.total_line_count(), 0);
        buf.push(b"a\nb\n");
        assert_eq!(buf.total_line_count(), 2);
        buf.push(b"c"); // 半行
        assert_eq!(buf.total_line_count(), 3);
        assert_eq!(buf.total_seen(), 5);

        let mut buf2 = OutputBuffer::new(4);
        buf2.push(b"l1\nl2\nl3\nl4\n"); // 截断下计数不丢
        assert_eq!(buf2.total_line_count(), 4);
    }

    /// 截断注记三形态：有路径（含导航）/ 降级（保存失败）/ 未溢出（空）
    #[test]
    fn spill_note_forms() {
        let mut sp = SpillStream::new(Some("s1"), "bash-x.log".into());
        sp.path = Some("D:/data/att.log".into());
        let n = sp.note(true, 100, 1000, 40);
        assert!(n.contains("完整输出 100 行 1000 字节已保存"));
        assert!(n.contains("第 61-100 行"));
        assert!(n.contains("grep <关键词>"));
        let mut sp2 = SpillStream::new(Some("s1"), "bash-x.log".into());
        sp2.disabled = true;
        assert!(sp2.note(true, 10, 100, 5).contains("仅保留尾部输出"));
        assert_eq!(sp2.note(false, 10, 100, 5), "");
        // 无会话 → 构造即降级
        let sp3 = SpillStream::new(None, "x".into());
        assert!(sp3.disabled);
    }

    #[test]
    fn shell_wrapper_per_platform() {
        let (prog, args) = shell_wrap("echo hi");
        if cfg!(windows) {
            assert_eq!(prog, "cmd.exe");
            assert_eq!(args, vec!["/c", "echo hi"]);
        } else {
            assert_eq!(prog, "bash");
            assert_eq!(args, vec!["-c", "echo hi"]);
        }
    }

    #[test]
    fn extract_missing_command_formats() {
        // dash/busybox 格式：命令名前有多级前缀（sh: 1: jq）
        assert_eq!(
            extract_missing_command("sh: 1: jq: command not found"),
            Some("jq".into())
        );
        // make 格式：错误行后跟汇总行（尾部窗口内仍能命中）
        assert_eq!(
            extract_missing_command(
                "make: foo: command not found\nmake: *** [Makefile:1: all] Error 127"
            ),
            Some("foo".into())
        );
        // 多条缺失：尾部优先
        let multi = "abc: command not found\ndef: command not found";
        assert_eq!(extract_missing_command(multi), Some("def".into()));
        assert_eq!(extract_missing_command("ok output"), None);
    }
}
