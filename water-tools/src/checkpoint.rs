// ── git/init 工具落点：工作区 baseline 仓库初始化（git2）──
// 2026-11-05 checkpoint 重构（设计 §2.2/§2.5）：checkpoint 引擎（写前 blob/
// turn 末建点/restore/diff/list/影子仓库）整体迁 #water-agent/src/checkpoint.rs；
// 本文件只保留 git 工具 init 子命令的落点 init_baseline_repo——git2 依赖在
// 本 crate 仅存此一处（Windows advapi32 链接补丁见 main.rs）。

use std::path::Path;

use crate::protocol::ToolsError;

fn cp_err<E: std::fmt::Display>(msg: E) -> ToolsError {
    ToolsError::CheckpointFailed(msg.to_string())
}

/// HEAD 引用解析：unborn（git init 后零提交，IDE 新建项目常态）→ None；
/// 其他错误（仓库损坏等）如实上抛——不与 unborn 混淆
fn head_of(repo: &git2::Repository) -> Result<Option<git2::Reference<'_>>, ToolsError> {
    match repo.head() {
        Ok(h) => Ok(Some(h)),
        Err(e) if e.code() == git2::ErrorCode::UnbornBranch => Ok(None),
        Err(e) => Err(cp_err(format!("读取 HEAD 失败: {e}"))),
    }
}

/// git 工具 init 子命令落点：把工作区初始化为 git 仓库并写 baseline 提交
/// （用户侧版本控制起点）。幂等：已是含提交仓库直接返回；已是仓库但 unborn
/// （init 后零提交）则补写 baseline。
/// 实现：index.add_all 全量入树（尊重 .gitignore；全新仓库无 ignore 文件即全收）
/// ——2026-11-05 重构后不再依赖内存分层树快照（build_workdir_tree 随引擎迁 agent）。
/// 同步 fn（全量扫描 + 提交），调用处（GitTool::execute）包 spawn_blocking。
pub fn init_baseline_repo(root: &Path) -> Result<String, ToolsError> {
    if let Ok(repo) = git2::Repository::open(root) {
        return match head_of(&repo)? {
            Some(_) => Ok("工作区已是含提交的 git 仓库，无需初始化。".into()),
            None => {
                commit_baseline(&repo)?;
                Ok("工作区已是 git 仓库（此前无提交），已补写 baseline 提交。".into())
            }
        };
    }
    let repo = git2::Repository::init(root)
        .map_err(|e| cp_err(format!("git init 失败: {e}")))?;
    commit_baseline(&repo)?;
    Ok("已初始化 git 仓库并写入 baseline 提交（全部现有文件）。".into())
}

/// baseline 提交：index.add_all → 落 index → write_tree → commit HEAD（根提交）
fn commit_baseline(repo: &git2::Repository) -> Result<(), ToolsError> {
    let mut index = repo.index().map_err(cp_err)?;
    index.add_all(["*"].iter(), git2::IndexAddOption::DEFAULT, None)
        .map_err(|e| cp_err(format!("index add_all 失败: {e}")))?;
    index.write().map_err(cp_err)?;
    let tree_oid = index.write_tree().map_err(cp_err)?;
    let tree = repo.find_tree(tree_oid).map_err(cp_err)?;
    let sig = git2::Signature::now("water-tools", "water@melon.local")
        .map_err(cp_err)?;
    repo.commit(Some("HEAD"), &sig, &sig, "water baseline", &tree, &[])
        .map_err(cp_err)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_baseline_repo_creates_and_idempotent() {
        let ws = tempfile::tempdir().unwrap();
        std::fs::write(ws.path().join("a.txt"), "v1").unwrap();
        std::fs::create_dir_all(ws.path().join("src")).unwrap();
        std::fs::write(ws.path().join("src").join("m.rs"), "fn m() {}").unwrap();

        let msg1 = init_baseline_repo(ws.path()).unwrap();
        assert!(msg1.contains("初始化"), "首次应初始化: {msg1}");
        let repo = git2::Repository::open(ws.path()).unwrap();
        assert!(repo.head().is_ok(), "baseline 后 HEAD 必须有提交");
        // baseline tree 含全部现有文件（含嵌套路径——index.add_all 原生支持）
        let tree = repo.head().unwrap().peel_to_tree().unwrap();
        assert!(tree.get_path(std::path::Path::new("src/m.rs")).is_ok());

        // 幂等：已是含提交仓库，直接返回说明
        let msg2 = init_baseline_repo(ws.path()).unwrap();
        assert!(msg2.contains("无需"), "二次调用应幂等: {msg2}");
    }

    #[test]
    fn init_baseline_repo_unborn_repo_backfills() {
        // 已 init 但零提交的仓库：补写 baseline 而不是报错
        let ws = tempfile::tempdir().unwrap();
        git2::Repository::init(ws.path()).unwrap();
        std::fs::write(ws.path().join("a.txt"), "v1").unwrap();
        let msg = init_baseline_repo(ws.path()).unwrap();
        assert!(msg.contains("baseline"), "unborn 仓库应补写 baseline: {msg}");
        let repo = git2::Repository::open(ws.path()).unwrap();
        assert!(repo.head().is_ok());
    }

    #[test]
    fn init_baseline_repo_respects_gitignore() {
        // add_all 走 git 语义：ignore 规则内文件不入 baseline（与旧快照引擎行为一致）
        let ws = tempfile::tempdir().unwrap();
        std::fs::write(ws.path().join("a.txt"), "v1").unwrap();
        std::fs::write(ws.path().join(".gitignore"), "ignored.txt\n").unwrap();
        std::fs::write(ws.path().join("ignored.txt"), "x").unwrap();
        init_baseline_repo(ws.path()).unwrap();
        let repo = git2::Repository::open(ws.path()).unwrap();
        let tree = repo.head().unwrap().peel_to_tree().unwrap();
        assert!(tree.get_path(std::path::Path::new("a.txt")).is_ok());
        assert!(tree.get_path(std::path::Path::new(".gitignore")).is_ok());
        assert!(tree.get_path(std::path::Path::new("ignored.txt")).is_err(),
            "ignore 规则内文件不得进 baseline");
    }
}
