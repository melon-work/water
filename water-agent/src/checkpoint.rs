// ── checkpoint per-turn 引擎（批1 自 water-tools 迁入重写）──
// 设计：未公开的设计文档
// 未公开的设计文档 §2。两层模型，废除旧的全量工作区扫描（21.3 事故根因）：
//   blob 层（写前、逐文件、即时）——agent 派发 write/edit 前把目标文件现内容
//     写入影子 ODB（内容寻址去重，O(单文件)；不存在 = 新建标记；bash 不 blob）；
//   点层（turn 末、聚合）——turn 内 touches 非空时把「触碰文件清单 + 前态 blob
//     引用 + bash 命令轨迹」写成一个清单 JSON = 一个 checkpoint。
// 载体不再用 git tree/commit/ref（那是全量模型的载体）：清单 JSON 文件 + ODB
// blob。checkpointId = "{sessionId}/{seq}"（与旧 ref 全名形不同——list 只读新
// 格式，旧 ref 静默不列）。
// 工程卫生：blob/建点/restore 全程 spawn_blocking + per-root tokio::Mutex
// （锁表内聚本引擎）；失败告警不拦截（可用性第一，§1.8）。

use std::path::{Path, PathBuf};
use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use crate::protocol::AgentError;

/// 单文件纳入 blob 的尺寸上限（>20MB 跳过进清单 skipped）
const MAX_BLOB_SIZE: u64 = 20 * 1024 * 1024;
/// 每会话保留的清单点数（超出删最旧 JSON；blob 留存——内容寻址去重下增长
/// = 修改量，天然有界，gc 一期不做）
const KEEP_POINTS_PER_SESSION: usize = 50;

/// per-root 串行化锁表（root hash → 互斥）：同 root 的 blob/建点/restore/
/// 对账互斥执行，防 ODB/清单并发写竞争
static ROOT_LOCKS: std::sync::LazyLock<DashMap<String, Arc<tokio::sync::Mutex<()>>>> =
    std::sync::LazyLock::new(|| DashMap::new());

// ── turn 内触碰聚合（agent_loop mutating 串行循环累积，turn 末建点入清单）──

/// 本 turn 触碰聚合：files（写前 blob 前态）+ skipped（超限/失败）+ bash 轨迹
#[derive(Default, Debug, Clone)]
pub struct TurnTouches {
    pub files: Vec<TouchRecord>,
    pub skipped: Vec<SkippedRecord>,
    pub bash_commands: Vec<BashTrace>,
}

impl TurnTouches {
    /// 任一维度有记录即非空（bash-only turn 也建点——命令轨迹供回溯分析，§1.4）
    pub fn is_empty(&self) -> bool {
        self.files.is_empty() && self.skipped.is_empty() && self.bash_commands.is_empty()
    }

    /// 该路径本 turn 是否已记录：首次写前 blob 即前态基线（每文件基线 = 首次
    /// 写前 blob 天然获得，§1.5）——后续再写不得覆盖
    pub fn already_touched(&self, path: &str) -> bool {
        self.files.iter().any(|f| f.path == path)
            || self.skipped.iter().any(|s| s.path == path)
    }
}

/// 写前 blob 前态记录（清单 files 条目的内存形）
#[derive(Debug, Clone)]
pub struct TouchRecord {
    /// 工作区相对路径（'/' 分隔，清单原样存储）
    pub path: String,
    /// 前态 blob OID（existed:false 无）
    pub oid: Option<String>,
    /// 写前是否存在（false = 新建文件，restore 时删除）
    pub existed: bool,
    /// 写前字节数
    pub size: u64,
}

/// 未纳入清单的文件记录（超限/读写失败——restore 不动，返回体带提示）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkippedRecord {
    pub path: String,
    pub reason: String,
}

/// bash 命令轨迹（盲写不做文件快照，记 command+isOk 供回溯分析，§1.4）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BashTrace {
    pub command: String,
    #[serde(default)]
    pub is_ok: bool,
}

/// 写前 blob 结果：Saved（前态记录）/ Skipped（超限或失败——不拦截执行）
pub enum BlobOutcome {
    Saved(TouchRecord),
    Skipped(SkippedRecord),
}

// ── 点清单（points/<sessionId>/<seq>.json，§2.1 结构）──

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PointManifest {
    pub turn_id: String,
    pub seq: u64,
    /// 建点时刻（秒级——与旧 list createdAt 同粒度）
    pub created_at: i64,
    #[serde(default)]
    pub files: Vec<PointFile>,
    #[serde(default)]
    pub skipped: Vec<SkippedRecord>,
    #[serde(default)]
    pub bash_commands: Vec<BashTrace>,
}

/// 清单文件条目：existed=false 表示写前不存在（新建文件，restore 时删除）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PointFile {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oid: Option<String>,
    pub existed: bool,
    #[serde(default)]
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// list 条目（checkpointId = "{sessionId}/{seq}"）
pub struct PointListItem {
    pub checkpoint_id: String,
    pub seq: u64,
    pub created_at: i64,
}

/// diff 条目（path + 变更行文本；与旧 diff_checkpoint 输出同形——纯 +/-/空格
/// 前缀行，无 hunk 头；前端 diff 字段仅作变更文件清单来源）
#[derive(Debug)]
pub struct DiffFile {
    pub path: String,
    pub diff: String,
}

/// restore 结果：清单 skipped 条目透出（返回体提示未恢复的文件）
#[derive(Debug)]
pub struct RestoreOutcome {
    pub skipped: Vec<SkippedRecord>,
}

// ── 路径与容器 ──

/// 相对路径 → 绝对（不 canonicalize：与旧 shadow_repo_dir 同规则——Windows 的
/// \\?\ 前缀会破坏 hash 稳定性与前缀判定）
fn absolutize(p: &Path) -> PathBuf {
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(p)
    }
}

/// 影子容器目录 hash：DefaultHasher(root 绝对路径字符串) 取 16-hex（规则同旧
/// shadow_repo_dir——本机数据目录内区分几个工作区，碰撞概率可忽略；稳定性
/// 只需本机跨进程一致）
fn root_hash(root: &Path) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    absolutize(root).to_string_lossy().to_string().hash(&mut h);
    format!("{:016x}", h.finish())
}

/// 影子 ODB 容器：data_dir/checkpoints/<16hex>/（含 ODB 仓库 .git 与 points/
/// 清单目录两块；hash 与旧引擎同规则——同工作区沿用既有容器目录）
fn shadow_dir(data_dir: &Path, root: &Path) -> PathBuf {
    absolutize(data_dir).join("checkpoints").join(root_hash(root))
}

/// 影子仓库打开（幂等：open 失败（首建）再 init）。仅作 ODB 用——不
/// set_workdir（旧引擎绑定工作目录是为全量 statuses/checkout；新模型逐文件
/// blob/写回，不需要也不应感知工作区）
fn open_odb(shadow: &Path) -> Result<git2::Repository, AgentError> {
    std::fs::create_dir_all(shadow)
        .map_err(|e| AgentError::CheckpointFailed(format!("创建影子仓库目录失败: {e}")))?;
    git2::Repository::open(shadow)
        .or_else(|_| git2::Repository::init(shadow))
        .map_err(|e| AgentError::CheckpointFailed(format!("open/init 影子仓库失败: {e}")))
}

/// 工作区路径解析：args path 相对（按 session.root_path）/ 绝对两态。
/// 绝对路径位于 root 外时原样保留（Path::join 绝对第二参自身即返回——
/// restore/diff 用同一解析函数，往返一致）
fn resolve_ws_path(root: &Path, path: &str) -> PathBuf {
    let p = Path::new(path);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        root.join(p)
    }
}

/// 清单存储形：相对 root 的 '/' 分隔路径（root 外绝对路径原样保留）。
/// pub：agent_loop 写前 blob 去重键同此归一（防同一文件混用绝对/相对路径
/// 重复入清单覆盖前态基线）
pub fn rel_path(root: &Path, path: &str) -> String {
    let abs = absolutize(&resolve_ws_path(root, path));
    let s = abs.to_string_lossy().to_string();
    let root_str = absolutize(root).to_string_lossy().to_string();
    let stripped = if let Some(rest) = s.strip_prefix(&format!("{root_str}/")) {
        rest.to_string()
    } else if let Some(rest) = s.strip_prefix(&format!("{root_str}\\")) {
        rest.to_string()
    } else {
        s
    };
    stripped.replace('\\', "/")
}

/// checkpointId 解析："{sessionId}/{seq}"（sessionId 自身不含 '/'——uuid 形；
/// rsplit 取末段为 seq，容忍未来 sessionId 含分隔符的演化）
fn parse_checkpoint_id(checkpoint_id: &str) -> Result<(String, u64), AgentError> {
    let bad = || AgentError::CheckpointNotFound(format!("checkpoint id 非法: {checkpoint_id}"));
    let (sid, seq) = checkpoint_id.rsplit_once('/').ok_or_else(bad)?;
    let seq: u64 = seq.parse().map_err(|_| bad())?;
    Ok((sid.to_string(), seq))
}

fn cp_fail<E: std::fmt::Display>(e: E) -> AgentError {
    AgentError::CheckpointFailed(e.to_string())
}

/// per-root 互斥 + spawn_blocking 执行同步 git2/fs 工作（同步 git2 跑在
/// async 任务里正是 21.3 事故根因——全程不得占用 tokio worker）。
/// key 为 root hash（先行计算，闭包可 move 捕获 root 本体）
async fn with_root_lock<T, F>(key: String, f: F) -> Result<T, AgentError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, AgentError> + Send + 'static,
{
    let lock = ROOT_LOCKS.entry(key)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone();
    let _guard = lock.lock().await;
    tokio::task::spawn_blocking(f).await
        .map_err(|e| AgentError::CheckpointFailed(format!("blocking join 失败: {e}")))?
}

// ── blob 层（写前、逐文件、即时）──

/// 写前 blob：读目标文件现内容 → 影子 ODB → 前态记录。文件不存在 =
/// existed:false 不写 blob（新建标记，restore 时删除）；>20MB / 读写失败 =
/// skipped 记录（引擎级失败也降级 skipped——告警不拦截，§1.8）
pub async fn blob_file(root: &Path, data_dir: &Path, path: &str) -> BlobOutcome {
    match blob_file_inner(root, data_dir, path).await {
        Ok(outcome) => outcome,
        Err(e) => {
            tracing::warn!("checkpoint blob 失败（{path}）: {e}");
            BlobOutcome::Skipped(SkippedRecord {
                path: path.to_string(),
                reason: format!("blob 失败: {e}"),
            })
        }
    }
}

async fn blob_file_inner(root: &Path, data_dir: &Path, path: &str) -> Result<BlobOutcome, AgentError> {
    let root = root.to_path_buf();
    let data_dir = data_dir.to_path_buf();
    let path = path.to_string();
    let key = root_hash(&root);
    with_root_lock(key, move || {
        let repo = open_odb(&shadow_dir(&data_dir, &root))?;
        Ok(blob_file_sync(&repo, &root, &path))
    }).await
}

/// blob 单文件（同步体）：失败一律降级 skipped，不向调用方报错
fn blob_file_sync(repo: &git2::Repository, root: &Path, path: &str) -> BlobOutcome {
    let rel = rel_path(root, path);
    let full = resolve_ws_path(root, path);
    let Ok(meta) = std::fs::metadata(&full) else {
        // 写前不存在：新建文件标记（无 blob，restore 时删除）
        return BlobOutcome::Saved(TouchRecord { path: rel, oid: None, existed: false, size: 0 });
    };
    if !meta.is_file() {
        return BlobOutcome::Skipped(SkippedRecord { path: rel, reason: "非普通文件未纳入".into() });
    }
    let size = meta.len();
    if size > MAX_BLOB_SIZE {
        return BlobOutcome::Skipped(SkippedRecord {
            path: rel,
            reason: format!(">20MB（{size} 字节）未纳入"),
        });
    }
    let content = match std::fs::read(&full) {
        Ok(c) => c,
        Err(e) => return BlobOutcome::Skipped(SkippedRecord { path: rel, reason: format!("读取失败: {e}") }),
    };
    match repo.blob(&content) {
        Ok(oid) => BlobOutcome::Saved(TouchRecord {
            path: rel, oid: Some(oid.to_string()), existed: true, size,
        }),
        Err(e) => BlobOutcome::Skipped(SkippedRecord { path: rel, reason: format!("ODB 写入失败: {e}") }),
    }
}

// ── 点层（turn 末、聚合）──

/// 建点：touches 聚合写清单 JSON（seq 由调用方预分配）；写后执行保留策略。
/// 纯 JSON 落盘（blob 已在写前即时入 ODB），tmp+rename 原子写防半截清单
pub async fn save_point(
    root: &Path,
    data_dir: &Path,
    session_id: &str,
    seq: u64,
    turn_id: &str,
    touches: TurnTouches,
) -> Result<PointManifest, AgentError> {
    let root = root.to_path_buf();
    let data_dir = data_dir.to_path_buf();
    let session_id = session_id.to_string();
    let turn_id = turn_id.to_string();
    let key = root_hash(&root);
    with_root_lock(key, move || {
        let manifest = PointManifest {
            turn_id,
            seq,
            created_at: chrono::Utc::now().timestamp(),
            files: touches.files.into_iter().map(|t| PointFile {
                path: t.path,
                oid: t.oid,
                existed: t.existed,
                size: t.size,
                note: (!t.existed).then(|| "新建文件（restore 时删除）".to_string()),
            }).collect(),
            skipped: touches.skipped,
            bash_commands: touches.bash_commands,
        };
        let dir = shadow_dir(&data_dir, &root).join("points").join(&session_id);
        std::fs::create_dir_all(&dir).map_err(cp_fail)?;
        let tmp = dir.join(format!("{seq}.json.tmp"));
        let final_path = dir.join(format!("{seq}.json"));
        std::fs::write(&tmp, serde_json::to_string_pretty(&manifest).map_err(cp_fail)?)
            .map_err(cp_fail)?;
        std::fs::rename(&tmp, &final_path).map_err(cp_fail)?;
        // 保留策略：每会话只留最近 KEEP_POINTS_PER_SESSION 个（删旧 JSON；blob 留存）
        retain_recent(&dir)?;
        Ok(manifest)
    }).await
}

/// 保留策略：按 seq 数值序删最旧清单（best-effort；读不到目录视作空）
fn retain_recent(dir: &Path) -> Result<(), AgentError> {
    let mut seqs: Vec<u64> = std::fs::read_dir(dir).map_err(cp_fail)?
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            name.strip_suffix(".json").and_then(|s| s.parse().ok())
        })
        .collect();
    seqs.sort_unstable();
    if seqs.len() > KEEP_POINTS_PER_SESSION {
        for seq in &seqs[..seqs.len() - KEEP_POINTS_PER_SESSION] {
            let _ = std::fs::remove_file(dir.join(format!("{seq}.json")));
        }
    }
    Ok(())
}

/// 点清单读取（同步体；不存在 = -32094）
fn load_point_sync(shadow: &Path, session_id: &str, seq: u64) -> Result<PointManifest, AgentError> {
    let path = shadow.join("points").join(session_id).join(format!("{seq}.json"));
    let raw = std::fs::read_to_string(&path)
        .map_err(|_| AgentError::CheckpointNotFound(format!("checkpoint 不存在: {session_id}/{seq}")))?;
    serde_json::from_str(&raw).map_err(cp_fail)
}

/// list：glob 会话 points 目录（旧 git ref 点静默不列——21.3 影子仓已清）
pub async fn list_points(root: &Path, data_dir: &Path, session_id: &str) -> Result<Vec<PointListItem>, AgentError> {
    let root = root.to_path_buf();
    let data_dir = data_dir.to_path_buf();
    let session_id = session_id.to_string();
    let key = root_hash(&root);
    with_root_lock(key, move || {
        let dir = shadow_dir(&data_dir, &root).join("points").join(&session_id);
        let mut out = Vec::new();
        for entry in std::fs::read_dir(&dir).map_err(cp_fail)?.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            let Some(seq_str) = name.strip_suffix(".json") else { continue };
            let Ok(seq) = seq_str.parse::<u64>() else { continue };
            // createdAt 取清单内记录（清单损坏跳过不列——防御）
            let created = std::fs::read_to_string(entry.path()).ok()
                .and_then(|raw| serde_json::from_str::<PointManifest>(&raw).ok())
                .map(|m| m.created_at)
                .unwrap_or(0);
            out.push(PointListItem {
                checkpoint_id: format!("{session_id}/{seq}"),
                seq,
                created_at: created,
            });
        }
        out.sort_by_key(|i| i.seq);
        Ok(out)
    }).await
}

/// 点清单读取（async 面）
pub async fn load_point(root: &Path, data_dir: &Path, session_id: &str, seq: u64) -> Result<PointManifest, AgentError> {
    let shadow = shadow_dir(data_dir, root);
    let session_id = session_id.to_string();
    let key = root_hash(root);
    with_root_lock(key, move || load_point_sync(&shadow, &session_id, seq)).await
}

/// seq 预分配（turn 首个 mutating 派发前 / restore 安全点）：max+1。
/// 设计口径为 list().len()+1——保留策略删最旧后 len 回退会与现存点撞号
/// （撞号 = 覆盖最新清单），max+1 在未裁剪时与 len+1 等值且免撞
pub async fn next_seq(root: &Path, data_dir: &Path, session_id: &str) -> u64 {
    list_points(root, data_dir, session_id).await
        .map(|v| v.last().map(|i| i.seq + 1).unwrap_or(1))
        .unwrap_or(1)
}

/// diff：清单内文件前态 blob vs 工作区现内容逐文件 diff（不再全工作区）。
/// 无差异文件不出条目（旧引擎同语义——前端以 files 清单为变更文件列表）
pub async fn diff_point(root: &Path, data_dir: &Path, checkpoint_id: &str) -> Result<Vec<DiffFile>, AgentError> {
    let (sid, seq) = parse_checkpoint_id(checkpoint_id)?;
    let root = root.to_path_buf();
    let data_dir = data_dir.to_path_buf();
    let key = root_hash(&root);
    with_root_lock(key, move || {
        let shadow = shadow_dir(&data_dir, &root);
        let manifest = load_point_sync(&shadow, &sid, seq)?;
        let repo = open_odb(&shadow)?;
        let mut out = Vec::new();
        for f in &manifest.files {
            let full = resolve_ws_path(&root, &f.path);
            match &f.oid {
                Some(oid_str) => {
                    // 前态 blob 存在：blob vs 工作区现内容（现缺失 = 整文件删除）
                    let oid = git2::Oid::from_str(oid_str).map_err(cp_fail)?;
                    let blob = repo.find_blob(oid)
                        .map_err(|e| cp_fail(format!("读前态 blob 失败（{}）: {e}", f.path)))?;
                    let old = blob.content().to_vec();
                    match std::fs::read(&full) {
                        Ok(cur) => {
                            if cur == old {
                                continue; // 无变化不出条目
                            }
                            let diff = blob_vs_current(&blob, &f.path, &cur)?;
                            out.push(DiffFile { path: f.path.clone(), diff });
                        }
                        Err(_) => {
                            out.push(DiffFile { path: f.path.clone(), diff: deleted_diff(&old, &f.path) });
                        }
                    }
                }
                None => {
                    // 新建文件（写前不存在，无前态 blob）：前态 = 不存在，现内容整体为新增
                    if let Ok(cur) = std::fs::read(&full) {
                        out.push(DiffFile { path: f.path.clone(), diff: added_diff(&cur, &f.path) });
                    }
                }
            }
        }
        Ok(out)
    }).await
}

/// blob vs 现内容 → 变更行文本（git2 便捷 API：Patch::from_blob_and_buffer；
/// 输出取 +/-/空格 前缀行——与旧 diff_checkpoint 的 DiffFormat::Patch 收集形一致）
fn blob_vs_current(blob: &git2::Blob, path: &str, current: &[u8]) -> Result<String, AgentError> {
    let p = Path::new(path);
    let patch = git2::Patch::from_blob_and_buffer(blob, Some(p), current, Some(p), None)
        .map_err(cp_fail)?;
    let mut out = String::new();
    for h in 0..patch.num_hunks() {
        let n = patch.num_lines_in_hunk(h).map_err(cp_fail)?;
        for i in 0..n {
            let line = patch.line_in_hunk(h, i).map_err(cp_fail)?;
            let origin = line.origin();
            if matches!(origin, '+' | '-' | ' ') {
                out.push(origin);
                out.push_str(&String::from_utf8_lossy(line.content()));
            }
        }
    }
    Ok(out)
}

/// 整文件删除 diff（前态 blob 存在、工作区现缺失——git2 无 blob→无 便捷 API，
/// 手写同形输出：每行 '-' 前缀）
fn deleted_diff(old: &[u8], path: &str) -> String {
    let mut out = format!("[已删除] {path}\n");
    for l in split_lines(old) {
        out.push('-');
        out.push_str(&l);
        out.push('\n');
    }
    out
}

/// 新增文件 diff（写前不存在、现存在：每行 '+' 前缀）
fn added_diff(new: &[u8], path: &str) -> String {
    let mut out = format!("[新建] {path}\n");
    for l in split_lines(new) {
        out.push('+');
        out.push_str(&l);
        out.push('\n');
    }
    out
}

/// 行切分（\n 分隔、去尾 \r——CRLF 容忍）
fn split_lines(bytes: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(bytes)
        .lines()
        .map(|l| l.strip_suffix('\r').unwrap_or(l).to_string())
        .collect()
}

/// 按清单 oid 读前态内容（DiffEditor 原始侧数据源；lossy UTF-8 与旧一致）
pub async fn file_content(root: &Path, data_dir: &Path, checkpoint_id: &str, path: &str) -> Result<String, AgentError> {
    let (sid, seq) = parse_checkpoint_id(checkpoint_id)?;
    let root = root.to_path_buf();
    let data_dir = data_dir.to_path_buf();
    let path = path.to_string();
    let query = rel_path(&root, &path);
    let key = root_hash(&root);
    with_root_lock(key, move || {
        let shadow = shadow_dir(&data_dir, &root);
        let manifest = load_point_sync(&shadow, &sid, seq)?;
        let Some(f) = manifest.files.iter().find(|f| f.path == query) else {
            return Err(AgentError::CheckpointFailed(format!("checkpoint 中无此文件: {path}")));
        };
        let Some(oid_str) = &f.oid else {
            // 新建文件条目（写前不存在）：前态即不存在——无内容可读
            return Err(AgentError::CheckpointFailed(format!(
                "该文件在此 checkpoint 时不存在（新建文件，无前态内容）: {path}")));
        };
        let oid = git2::Oid::from_str(oid_str).map_err(cp_fail)?;
        let repo = open_odb(&shadow)?;
        let blob = repo.find_blob(oid)
            .map_err(|e| cp_fail(format!("读 blob 失败（{path}）: {e}")))?;
        Ok(String::from_utf8_lossy(blob.content()).to_string())
    }).await
}

/// restore（§2.3 新语义）：按清单逐文件恢复——existed → 前态 blob 写回；
/// !existed → 删除文件；skipped 不动；**清单外文件一律不动**（对比旧 force
/// checkout 全工作区会误删其他未跟踪文件——新模型天然消除该风险）。
/// 调用方须先建安全点（safety_touches + save_point）
pub async fn restore_point(root: &Path, data_dir: &Path, checkpoint_id: &str) -> Result<RestoreOutcome, AgentError> {
    let (sid, seq) = parse_checkpoint_id(checkpoint_id)?;
    let root = root.to_path_buf();
    let data_dir = data_dir.to_path_buf();
    let key = root_hash(&root);
    with_root_lock(key, move || {
        let shadow = shadow_dir(&data_dir, &root);
        let manifest = load_point_sync(&shadow, &sid, seq)?;
        let repo = open_odb(&shadow)?;
        for f in &manifest.files {
            let full = resolve_ws_path(&root, &f.path);
            if f.existed {
                let Some(oid_str) = &f.oid else {
                    continue; // 理论不可达（existed 必有 oid）——防御跳过
                };
                let oid = git2::Oid::from_str(oid_str).map_err(cp_fail)?;
                let blob = repo.find_blob(oid)
                    .map_err(|e| cp_fail(format!("读前态 blob 失败（{}）: {e}", f.path)))?;
                if let Some(parent) = full.parent() {
                    std::fs::create_dir_all(parent).map_err(cp_fail)?;
                }
                std::fs::write(&full, blob.content()).map_err(cp_fail)?;
            } else {
                match std::fs::remove_file(&full) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(cp_fail(format!("删除新建文件失败（{}）: {e}", f.path))),
                }
            }
        }
        Ok(RestoreOutcome { skipped: manifest.skipped.clone() })
    }).await
}

/// restore 前安全点素材（平移旧 tools main.rs:493-496 语义）：目标清单内文件
/// 的现内容 blob 一份——restore 误操作可再回滚到 restore 前状态。
/// 目标清单 skipped 条目不动（restore 不触碰，无需入安全点）
pub async fn safety_touches(root: &Path, data_dir: &Path, checkpoint_id: &str) -> Result<TurnTouches, AgentError> {
    let (sid, seq) = parse_checkpoint_id(checkpoint_id)?;
    let manifest = load_point(root, data_dir, &sid, seq).await?;
    let mut touches = TurnTouches::default();
    for f in &manifest.files {
        if touches.already_touched(&f.path) {
            continue;
        }
        match blob_file(root, data_dir, &f.path).await {
            BlobOutcome::Saved(rec) => touches.files.push(rec),
            BlobOutcome::Skipped(rec) => touches.skipped.push(rec),
        }
    }
    Ok(touches)
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── blob 去重：同内容两次写同 oid（ODB 内容寻址）；不存在文件 = 新建标记 ──
    #[tokio::test]
    async fn blob_dedupe_same_content_same_oid() {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        std::fs::write(ws.path().join("a.txt"), b"v1-content").unwrap();

        let BlobOutcome::Saved(r1) = blob_file(ws.path(), data.path(), "a.txt").await else {
            panic!("存在文件应 Saved");
        };
        assert!(r1.existed);
        assert_eq!(r1.size, 10);
        let oid1 = r1.oid.clone().expect("存在文件应有 oid");

        // 同内容再 blob：内容寻址去重 → 同 oid
        let BlobOutcome::Saved(r2) = blob_file(ws.path(), data.path(), "a.txt").await else {
            panic!("第二次应 Saved");
        };
        assert_eq!(r2.oid.as_deref(), Some(oid1.as_str()), "同内容两次写同 oid");

        // 相对/绝对路径两态解析一致（清单存储形相同）
        let abs = ws.path().join("a.txt");
        let BlobOutcome::Saved(r3) = blob_file(ws.path(), data.path(), abs.to_str().unwrap()).await else {
            panic!("绝对路径应 Saved");
        };
        assert_eq!(r3.path, "a.txt", "绝对入参归一为相对存储形");

        // 不存在文件：existed:false 无 oid（不写 blob）
        let BlobOutcome::Saved(r4) = blob_file(ws.path(), data.path(), "new.txt").await else {
            panic!("不存在文件也应 Saved（新建标记）");
        };
        assert!(!r4.existed);
        assert!(r4.oid.is_none());
    }

    // ── roundtrip：改文件 → restore 回前态；bash 轨迹随清单落盘 ──
    #[tokio::test]
    async fn roundtrip_restore_modified_file() {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(ws.path().join("src")).unwrap();
        std::fs::write(ws.path().join("src").join("a.rs"), "fn main() { v1 }").unwrap();

        // 写前 blob（相对路径入参）
        let mut touches = TurnTouches::default();
        let BlobOutcome::Saved(rec) = blob_file(ws.path(), data.path(), "src/a.rs").await else {
            panic!("blob 应 Saved");
        };
        touches.files.push(rec);
        touches.bash_commands.push(BashTrace { command: "cargo build".into(), is_ok: true });

        let manifest = save_point(ws.path(), data.path(), "s1", 1, "t1", touches).await.unwrap();
        assert_eq!(manifest.files.len(), 1);
        assert_eq!(manifest.bash_commands.len(), 1);
        assert_eq!(manifest.created_at, chrono::Utc::now().timestamp(), "createdAt 秒级");

        // list：checkpointId = "{sid}/{seq}"
        let items = list_points(ws.path(), data.path(), "s1").await.unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].checkpoint_id, "s1/1");
        assert_eq!(items[0].seq, 1);

        // 工具改写文件 → restore 回前态
        std::fs::write(ws.path().join("src").join("a.rs"), "fn main() { v2-rewritten }").unwrap();
        restore_point(ws.path(), data.path(), "s1/1").await.unwrap();
        assert_eq!(
            std::fs::read_to_string(ws.path().join("src").join("a.rs")).unwrap(),
            "fn main() { v1 }");
    }

    // ── 新建文件 restore 后被删；已删文件 restore 后写回（前态 blob 仍在）──
    #[tokio::test]
    async fn new_file_removed_and_deleted_file_restored() {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        std::fs::write(ws.path().join("keep.txt"), "old").unwrap();

        let mut touches = TurnTouches::default();
        let BlobOutcome::Saved(existing) = blob_file(ws.path(), data.path(), "keep.txt").await else {
            panic!()
        };
        assert!(existing.existed);
        touches.files.push(existing);
        let BlobOutcome::Saved(created) = blob_file(ws.path(), data.path(), "born.txt").await else {
            panic!()
        };
        assert!(!created.existed, "写前不存在 = 新建标记");
        touches.files.push(created);
        save_point(ws.path(), data.path(), "s1", 1, "t1", touches).await.unwrap();

        // 工具执行后：keep.txt 被改、born.txt 被建
        std::fs::write(ws.path().join("keep.txt"), "changed").unwrap();
        std::fs::write(ws.path().join("born.txt"), "created-by-agent").unwrap();
        restore_point(ws.path(), data.path(), "s1/1").await.unwrap();
        assert_eq!(std::fs::read_to_string(ws.path().join("keep.txt")).unwrap(), "old", "改动文件回前态");
        assert!(!ws.path().join("born.txt").exists(), "新建文件 restore 后被删");

        // 反向：restore 后再删 keep.txt → 再 restore 仍可写回（blob 留存）
        std::fs::remove_file(ws.path().join("keep.txt")).unwrap();
        restore_point(ws.path(), data.path(), "s1/1").await.unwrap();
        assert_eq!(std::fs::read_to_string(ws.path().join("keep.txt")).unwrap(), "old");
    }

    // ── >20MB 跳过：进清单 skipped，restore 不动该文件 ──
    #[tokio::test]
    async fn oversize_file_skipped() {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(ws.path().join("models")).unwrap();
        let big = vec![0u8; MAX_BLOB_SIZE as usize + 1];
        std::fs::write(ws.path().join("models").join("big.bin"), &big).unwrap();

        let outcome = blob_file(ws.path(), data.path(), "models/big.bin").await;
        let BlobOutcome::Skipped(rec) = outcome else {
            panic!("超限文件应 Skipped");
        };
        assert!(rec.reason.contains("20MB"), "skip 原因标注上限: {}", rec.reason);

        let mut touches = TurnTouches::default();
        touches.skipped.push(rec);
        save_point(ws.path(), data.path(), "s1", 1, "t1", touches).await.unwrap();

        // restore 不动 skipped 文件
        std::fs::write(ws.path().join("models").join("big.bin"), b"trimmed").unwrap();
        let outcome = restore_point(ws.path(), data.path(), "s1/1").await.unwrap();
        assert_eq!(outcome.skipped.len(), 1, "restore 返回体带 skipped 提示");
        assert_eq!(
            std::fs::read(ws.path().join("models").join("big.bin")).unwrap(),
            b"trimmed", "skipped 文件 restore 不动");
    }

    // ── 保留上限 50：只留最近 50 个 seq（旧 JSON 删、blob 留存）──
    #[tokio::test]
    async fn retention_keeps_recent_50() {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        std::fs::write(ws.path().join("a.txt"), "v1").unwrap();
        let rec = match blob_file(ws.path(), data.path(), "a.txt").await {
            BlobOutcome::Saved(r) => r,
            _ => panic!(),
        };

        for seq in 1..=(KEEP_POINTS_PER_SESSION as u64 + 5) {
            let touches = TurnTouches { files: vec![rec.clone()], ..Default::default() };
            save_point(ws.path(), data.path(), "s1", seq, "t1", touches).await.unwrap();
        }
        let items = list_points(ws.path(), data.path(), "s1").await.unwrap();
        assert_eq!(items.len(), KEEP_POINTS_PER_SESSION, "裁剪到上限");
        assert_eq!(items.first().unwrap().seq, 6, "最旧被删");
        assert_eq!(items.last().unwrap().seq, KEEP_POINTS_PER_SESSION as u64 + 5, "最新保留");

        // blob 留存：最旧点的 oid 仍可读前态（restore 仍可用）
        let outcome = restore_point(ws.path(), data.path(), &items.first().unwrap().checkpoint_id).await;
        assert!(outcome.is_ok(), "旧清单被删但 blob 未清：现存点 restore 正常");
        assert_eq!(std::fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v1");
    }

    // ── 清单 JSON 往返：serde 序列化/反序列化字段保真（§2.1 结构）──
    #[test]
    fn manifest_json_roundtrip() {
        let m = PointManifest {
            turn_id: "t-abc".into(),
            seq: 3,
            created_at: 1762_000_000,
            files: vec![
                PointFile {
                    path: "src/a.rs".into(),
                    oid: Some("0123456789abcdef0123456789abcdef01234567".into()),
                    existed: true,
                    size: 1234,
                    note: None,
                },
                PointFile {
                    path: "out.log".into(),
                    oid: None,
                    existed: false,
                    size: 0,
                    note: Some("新建文件（restore 时删除）".into()),
                },
            ],
            skipped: vec![SkippedRecord { path: "models/big.bin".into(), reason: ">20MB（1 字节）未纳入".into() }],
            bash_commands: vec![BashTrace { command: "wget x".into(), is_ok: false }],
        };
        let v = serde_json::to_value(&m).unwrap();
        // wire 形（camelCase）抽查
        assert_eq!(v["turnId"], "t-abc");
        assert_eq!(v["files"][0]["oid"], "0123456789abcdef0123456789abcdef01234567");
        assert_eq!(v["files"][1]["existed"], false);
        assert_eq!(v["skipped"][0]["path"], "models/big.bin");
        assert_eq!(v["bashCommands"][0]["isOk"], false);
        // 往返保真
        let back: PointManifest = serde_json::from_value(v).unwrap();
        assert_eq!(back.turn_id, m.turn_id);
        assert_eq!(back.seq, m.seq);
        assert_eq!(back.files.len(), 2);
        assert_eq!(back.files[0].oid, m.files[0].oid);
        assert_eq!(back.files[1].note, m.files[1].note);
        assert_eq!(back.skipped[0].reason, m.skipped[0].reason);
        assert_eq!(back.bash_commands[0].command, "wget x");
        assert!(!back.bash_commands[0].is_ok);
    }

    // ── diff/fileContent/错误码：改文件出 +/- 行；前态读取；不存在点 -32094 ──
    #[tokio::test]
    async fn diff_filecontent_and_notfound_error() {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        std::fs::write(ws.path().join("a.txt"), "line1\nline2\n").unwrap();

        let mut touches = TurnTouches::default();
        let BlobOutcome::Saved(rec) = blob_file(ws.path(), data.path(), "a.txt").await else { panic!() };
        touches.files.push(rec);
        save_point(ws.path(), data.path(), "s1", 1, "t1", touches).await.unwrap();

        // 无变化：diff 不出条目
        assert!(diff_point(ws.path(), data.path(), "s1/1").await.unwrap().is_empty());

        // 改动：出 +/- 变更行（无 hunk 头——旧收集形）
        std::fs::write(ws.path().join("a.txt"), "line1\nline2-changed\nline3\n").unwrap();
        let files = diff_point(ws.path(), data.path(), "s1/1").await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, "a.txt");
        assert!(files[0].diff.contains("-line2\n"), "diff 含删除行: {}", files[0].diff);
        assert!(files[0].diff.contains("+line2-changed\n"));
        assert!(files[0].diff.contains("+line3\n"));

        // fileContent：读前态（与工作区现内容独立）
        let content = file_content(ws.path(), data.path(), "s1/1", "a.txt").await.unwrap();
        assert_eq!(content, "line1\nline2\n");
        // 不在清单内的文件：-32093（同旧 read_file_at_missing_path 语义）
        let err = file_content(ws.path(), data.path(), "s1/1", "nope.txt").await.unwrap_err();
        assert_eq!(err.code(), -32093);
        assert!(err.to_string().contains("无此文件"));

        // 不存在的点：-32094（码值与前端 error-handler.ts 对齐）
        let err = restore_point(ws.path(), data.path(), "s1/999").await.unwrap_err();
        assert_eq!(err.code(), -32094);
        let err = diff_point(ws.path(), data.path(), "s1/999").await.unwrap_err();
        assert_eq!(err.code(), -32094);
        // 非法 id 形：-32094
        let err = parse_notfound("not-a-checkpoint-id").await;
        assert_eq!(err, -32094);
    }

    async fn parse_notfound(id: &str) -> i64 {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        diff_point(ws.path(), data.path(), id).await.unwrap_err().code()
    }

    // ── next_seq：max+1（保留策略裁剪后 len 回退也不撞号）──
    #[tokio::test]
    async fn next_seq_is_max_plus_one() {
        let ws = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        std::fs::write(ws.path().join("a.txt"), "v1").unwrap();

        // 手造两个点：seq 1 与 seq 100（稀疏）
        for seq in [1u64, 100] {
            let touches = TurnTouches::default();
            save_point(ws.path(), data.path(), "s1", seq, "t", touches).await.unwrap();
        }
        assert_eq!(next_seq(ws.path(), data.path(), "s1").await, 101, "max+1 而非 len+1（=3 会撞 100 前的空洞语义）");
        // 空会话：1 起
        assert_eq!(next_seq(ws.path(), data.path(), "s-none").await, 1);
    }
}
