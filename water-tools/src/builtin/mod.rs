// ── builtin 工具集（迁自 water-agent src/tools/；task/memory/skill 留守 agent）──

pub mod background;
pub mod bash;
pub mod fs_tools;
pub mod query_tools;
pub mod web_fetch;

use std::sync::Arc;

use super::registry::Tool;

pub fn p0_builtin() -> Vec<Arc<dyn Tool>> {
    vec![
        Arc::new(fs_tools::ReadTool),
        Arc::new(fs_tools::WriteTool),
        Arc::new(fs_tools::EditTool),
        Arc::new(query_tools::GlobTool),
        Arc::new(query_tools::GrepTool),
        Arc::new(query_tools::GitTool),
        Arc::new(bash::BashTool),
        // 批3 §3.4 后台 bash 配套：游标增量读取 + 终止（contributes/tools/*.json 双注册）
        Arc::new(background::BashOutputTool),
        Arc::new(background::BashStopTool),
        Arc::new(web_fetch::WebFetchTool),
    ]
}
