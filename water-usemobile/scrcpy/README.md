# scrcpy-server 产物（剪贴板输入通道）

`scrcpy-server-v1.17`：[Genymobile/scrcpy](https://github.com/Genymobile/scrcpy) v1.17 源码的
server 模块构建产物（`server:assembleRelease`），**Apache-2.0**。water-usemobile 仅消费其
控制协议的 `SET_CLIPBOARD(paste)` 一条消息（中文/含 % 文本输入绕开输入法），不涉及视频流。

- 版本：1.17（`versionCode 20`；15 个位置参数协议，SET_CLIPBOARD = type 8 + paste 标志 + len + utf8）
- 构建：2026-10-26 本机从上游 v1.17 tag 源码离线缓存 + google maven 构建（产物 34930 字节）
- 运行时推送到设备 `/data/local/tmp/usemobile-scrcpy-server`，`app_process` 前台运行
 （免 root、免安装 APK）；控制 socket 关闭即自退出，插件侧另有 idle 回收与 kill 兜底
- 设计与真机实证记录：`未公开的设计文档` §10a/§13
