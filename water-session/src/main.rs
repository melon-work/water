// #water-session — 会话账本（权威双轨 JSONL）+ 会话配置 + 前端门面 + append 事件
// 协议栈同构 water-llm/water-guard/water-agent（手写 stdio 帧；melon 帧 JSON-RPC）。
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc，挂起表在核心里）；收帧循环见 main 末尾。

use std::sync::Arc;

use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::{Inbound, IncomingRequest};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod attachments;
mod context_projection;
mod facade;
mod ledger;
mod meta;
mod notify;
mod projection;
mod protocol;
mod publish;
mod rpc;
mod subscriptions;
mod timeline;

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub ledger: ledger::Ledger,
    pub meta: meta::MetaStore,
    /// 会话忙碌态：sid → 当前执行 turnId（D1：从账本 trace 派生 + 内存缓存；
    /// 崩溃恢复经 submit 僵尸核实收敛）
    pub busy: DashMap<String, String>,
    /// 已确认 idle 的会话集（未公开的设计文档 §5.4 执行投影）：启动一次性遍历全部 meta 经
    /// ensure_busy_loaded 扫 trace 后确认（与 busy 互斥维护——置忙撤销、关账
    /// 回填）；此后 session/list 等 execution 快照读取零 trace 重扫
    pub exec_idle_confirmed: DashMap<String, ()>,
    /// 每会话 append 串行锁（seq 物理单调与 turn 迁移原子性的前提）
    pub locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
    /// 每会话权威时间线；仅在对应 session_lock 持锁期间加载与修改。
    pub timelines: DashMap<String, timeline::SessionTimeline>,
    /// 订阅纪元（未公开的设计文档 §5.1）：进程启动时生成，所有订阅响应回显；session
    /// 重启后客户端据 epoch 变化重订（订阅仅内存，不持久化连接状态）
    pub epoch: String,
    /// 客户端详情集合订阅槽（未公开的设计文档 §5.2）：clientId → 唯一完整目标集合，
    /// 每次 session/detail/subscribe 整体替换；直发目标即槽键。
    pub detail_subs: DashMap<String, subscriptions::DetailSub>,
    /// 列表订阅槽（未公开的设计文档 §5.3）：(clientId, viewKey) → ListSub（数值 id +
    /// root 三态过滤）——与详情槽独立生命周期（§4 决策 2）
    pub list_subs: DashMap<(String, String), subscriptions::ListSub>,
    /// 列表投影唯一所有者（未公开的设计文档 §6.4）：seq 分配 + 摘要表 + 匹配槽事件产出
    /// 都在此临界区；快照同点取 (seq, 条目)。锁选型见 projection.rs 头注
    pub list_proj: std::sync::Mutex<projection::ProjInner>,
    /// 列表事件唯一有序通道（§6.4-3）：锁内按 seq 批量入队，drain 任务按序
    /// 转发 state.tx（UnboundedSender::send 同步不阻塞，锁内调用安全）
    pub list_tx: mpsc::UnboundedSender<Vec<Frame>>,
    /// drain 任务接收端（main 与测试经 projection::start_drain 取走并启动）
    pub list_rx: std::sync::Mutex<Option<mpsc::UnboundedReceiver<Vec<Frame>>>>,
    /// test-only：ensure_busy_loaded 实际扫描 trace 的次数（执行投影"快照路径
    /// 零重扫"断言用——轻量计数，不参与运行时逻辑）
    #[cfg(test)]
    pub busy_trace_scans: std::sync::atomic::AtomicU64,
    /// 会话附件累计写入量（attachments 域；首写按目录现状自愈初始化，
    /// 进程重启后重扫——见 attachments.rs 单会话总量防护）
    pub attachment_bytes: DashMap<String, u64>,
    pub data_dir: std::path::PathBuf,
}

impl State {
    pub fn new(tx: mpsc::Sender<Frame>, data_dir: std::path::PathBuf) -> Self {
        // 列表事件通道（§6.4-3）：State::new 只建通道；drain 任务须在有 tokio
        // 运行时的入口显式启动（main 与测试调 projection::start_drain——
        // State::new 也被同步测试直接调用，不能在此 spawn）
        let (list_tx, list_rx) = mpsc::unbounded_channel::<Vec<Frame>>();
        Self {
            rpc: rpc::new_rpc(tx.clone()),
            tx,
            ledger: ledger::Ledger::new(&data_dir),
            meta: meta::MetaStore::new(&data_dir),
            busy: DashMap::new(),
            exec_idle_confirmed: DashMap::new(),
            locks: DashMap::new(),
            timelines: DashMap::new(),
            epoch: uuid::Uuid::new_v4().to_string(),
            detail_subs: DashMap::new(),
            list_subs: DashMap::new(),
            list_proj: std::sync::Mutex::new(projection::ProjInner::default()),
            list_tx,
            list_rx: std::sync::Mutex::new(Some(list_rx)),
            attachment_bytes: DashMap::new(),
            #[cfg(test)]
            busy_trace_scans: std::sync::atomic::AtomicU64::new(0),
            data_dir,
        }
    }
}

const METHODS: &[&str] = &[
    "session/list", "session/get", "session/getPosture", "session/new", "session/configure",
    "session/compact", "session/rename", "session/delete", "session/fork", "session/resume",
    // 附件存储（工具截断溢出落盘；attachments.rs——write 覆盖写/append 流式追加）
    "session/attachment/write",
    "session/attachment/append",
    "session/submit",
    "session/getEntries",
    "session/getTimeline",
    "session/search",
    // 未公开的设计文档 §5.2 冷刷新任务身份索引：详情恢复从持久 task/subagent 事实取
    // taskId/taskRef/subSessionId，不依赖前端内存已知 taskId
    "session/taskIndex",
    "session/detail/subscribe",
    // 未公开的设计文档 §5.3 列表订阅族：订阅/一致快照/退订/审批快照（通知面
    // session/onListEvent 经 manifest 客户端 requires 声明）
    "session/list/subscribe", "session/list/snapshot",
    "session/list/unsubscribe", "session/list/approvals",
    "session/turn/steer", "session/turn/queue", "session/turn/queueRemove",
    "session/turn/interrupt", "session/turn/status",
    "session/approval/decide", "session/approval/listPending",
    "session/checkpoint/list", "session/checkpoint/diff", "session/checkpoint/restore", "session/checkpoint/fileContent",
    // 插件间（agent → session）
    "session/append",
    "session/turn/end",
    "session/relay",
    "session/timeline/start",
    "session/timeline/delta",
    "session/timeline/complete",
    // 方案 C'（内部计划 §2）：上下文投影存档——agent build 后转发终值
    // 投影落档（Request：agent 等回执）；读取面供前端「查看上下文/对比」
    "session/saveProjection",
    "session/getProjection",
    // 工具回调（contributes/tools 静态贡献 session_list/search/read——
    // water-tools 集中执行器经通用 provider fallback 派发）
    "tools/executeTool",
    // 注：未公开的设计文档 §7 生产者入口 session/publish 不在此列——它是 Notification 而
    // 非 Request（QoS-0 防回环，无 provides 面；METHODS 仅声明 Request 方法），
    // 处理在下方通知循环
];

#[tokio::main]
async fn main() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(filter)
        .try_init();

    let data_dir = std::env::var("WATER_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::PathBuf::from("data/water"));
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        tracing::error!("create data dir failed: {}", e);
    }

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(512);

    let state = Arc::new(State::new(tx.clone(), data_dir));

    // 列表事件唯一发送任务（未公开的设计文档 §6.4-3）：投影锁内按 seq 入队的批量帧由此
    // 按序转发出站通道——序号顺序=发送顺序
    projection::start_drain(&state);

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    tracing::info!("#water-session started (v{})", env!("CARGO_PKG_VERSION"));

    // M1b 启动种子（同步、服务循环前——快照就绪闸）：一次性构建执行投影
    // （busy 派生 + idle 确认集，后续列表快照零 trace 重扫）+ 列表投影种子。
    // 若异步执行，种子完成前的订阅 snapshot 会得到空集且无补偿事件。
    facade::startup_seed(&state);

    // 启动孤儿 turn 清扫（未公开的设计文档 §8.2 语义）：busy 会话逐个结构化探测；
    // agent 不可达（Transient）保持 busy 不动，仅 Unknown/Terminal 关账——
    // agent 未起时不得误杀在跑 turn
    {
        let st = state.clone();
        tokio::spawn(async move {
            facade::startup_reconcile(&st).await;
        });
    }

    // 周期对账常驻任务（未公开的设计文档 §8.2）：busy 集合低频核实 agent/turn/status——
    // agent 单独崩溃/终态通知丢失由此收敛；间隔常量见 facade::RECONCILE_INTERVAL_SECS
    //（与前端周期快照对齐）
    {
        let st = state.clone();
        tokio::spawn(facade::reconcile_loop(st));
    }

    while let Some(frame_result) = reader.next().await {
        let frame = match frame_result {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!("frame decode error: {}", e);
                continue;
            }
        };
        // 收帧循环模板（melon-rpc::plugin）：所有帧先经核心分诊，Mode 先于 body。
        // 响应投递给在途调用；progress / heartbeat 被忽略；不合法的入站消息由核心回协议错误。
        match state.rpc.on_frame(frame).await {
            Inbound::Consumed => {}
            Inbound::Request(ctx) => {
                if ctx.method() == "shutdown" {
                    tracing::info!("#water-session shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move { serve(ctx, st).await });
            }
            // 通知在读循环内按到达顺序处理（与迁移前一致）
            Inbound::Notification(notification) => {
                match notification.method() {
                    "initialized" => tracing::info!("#water-session initialized"),
                    // §8.3：client/disconnected {id}——该 routing_id 已从
                    // ClientManager 完全离场（host fanout 给所有 Running 插件），
                    // 清理其详情订阅槽（幂等）；其余通知保持忽略语义
                    "client/disconnected" => {
                        subscriptions::handle_client_disconnected(&state, notification.params())
                    }
                    // 未公开的设计文档 §7：session/publish——插件生产者（agent/tools/guard）客户端
                    // 事件统一入口。Notification 而非 Request：QoS-0 无响应面，也防
                    // guard→session 同步等待回环。source/形态/白名单校验与分发在
                    // publish::handle_publish（失败仅 warn 丢弃）；emit_detail 有出站
                    // await，spawn 独立任务避免阻塞读循环
                    "session/publish" => {
                        let st = state.clone();
                        let src = notification.source().map(str::to_string);
                        let params = notification.params().clone();
                        tokio::spawn(async move {
                            publish::handle_publish(&st, src, params).await;
                        });
                    }
                    _ => {}
                }
            }
            // cancel 意图已由核心标到在途请求上下文上（ctx.is_cancelled()）；本插件暂不据此中止
            Inbound::CancelRequested(route_id) => {
                tracing::debug!(route = %route_id, "cancel received for an in-flight request");
            }
            Inbound::Unmatched(frame) => {
                tracing::debug!(
                    target = ?frame.header.target,
                    route = ?frame.header.route_id,
                    "unmatched inbound frame dropped"
                );
            }
        }
    }

    tracing::info!("#water-session shutting down");
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

/// 入站请求的处理与回执：处理完恰好回一次。终态恰好一次由核心记账（规范 RE-2），
/// 回复带显式 Mode: final（RE-3）。
async fn serve(ctx: IncomingRequest, st: Arc<State>) {
    let source = ctx.source().map(str::to_string);
    let result = facade::handle_request(ctx.method(), ctx.params().clone(), source, &st).await;
    let sent = match result {
        Ok(v) => ctx.respond(v).await,
        Err(e) => ctx.respond_error(e.code(), e.to_string(), None).await,
    };
    if let Err(e) = sent {
        tracing::debug!(route = ctx.route_id(), error = %e, "reply not sent");
    }
}

async fn stdout_writer(
    mut writer: FramedWrite<tokio::io::Stdout, Codec>,
    mut rx: mpsc::Receiver<Frame>,
) {
    while let Some(frame) = rx.recv().await {
        if let Err(e) = writer.send(frame).await {
            tracing::error!("stdout write failed: {}", e);
            break;
        }
    }
    let _ = writer.close().await;
}
