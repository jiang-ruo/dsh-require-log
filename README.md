# dsh-require-log

把 DSH 会话内每次模型调用原样保存到工作区，用于调试、对比不同 API、观察上下文和记忆如何进入请求。

## 安装

从 npm 安装：

```sh
dsh plugin --profile <profile> add dsh-require-log
```

从 GitHub 安装：

```sh
dsh plugin --profile <profile> add github:<owner>/dsh-require-log
```

固定标签：

```sh
dsh plugin --profile <profile> add github:<owner>/dsh-require-log#v1.0.0
```

`<profile>` 换成目标 profile 名，例如 `desktop`。Desktop 的 `desktop` profile 用当前 Desktop 安装自带的 `dsh` 命令管理。

## 记录位置

```text
<workspace>/.dsh-require-log/sessions/<root_session_id>/
```

每个会话的输入框工具栏有“请求日志”switch，默认关闭。开启后该会话才记录；关闭立即停止。子会话跟随根会话开关。开关状态保存在 `<workspace>/.dsh-require-log/session-state.json`。

根会话：

```text
000001.dsh.json
000001.http.json
```

子会话统一挂在根会话目录下，目录名带来源前缀：

```text
sessions/<root_session_id>/<source>-<child_session_id>/000001.dsh.json
sessions/<root_session_id>/<source>-<child_session_id>/000001.http.json
```

`<source>` 取会话的 `origin`：`subagent`（子 agent）、`side`（侧边对话）、`rewind`（旧版回退会话）。没有 `origin` 但有父会话的记 `unknown`——历史遗留的 fork 和没写 `origin` 的插件都落在这里。根会话用裸会话 ID，没有前缀。

一次模型调用一个主记录 + 一个 `.http.json` HTTP 附件。HTTP 附件抓不到时写 `available: false`，不伪造。不自动删除，手动清理。

## 记录内容

- 完整 DSH 请求单：provider、model、system、messages、tools、参数。
- 完整响应：内容块、文本、推理、工具调用、usage、finish reason、错误、原始 chunk 序列。
- 时间：开始、结束、耗时、首 token。
- 会话关系：session、root session、parent session、turn、call index。
- HTTP 层：通过拦截 `fetch` 尝试保存 provider 实际请求；抓不到时 `.http.json` 写 `available: false`，不伪造。

## 隐私

- 正文原样保存，不脱敏、不截断。
- `Authorization`、`Proxy-Authorization`、`Cookie`、`Set-Cookie` 和 API key 类字段只保留字段名，值替换为等长 `*`。
- 仅本机落盘，不上传网络。

## 限制

- 不做查看界面、搜索、重放、自动清理、差异分析。
- 日志写入失败不影响模型调用。
- 没有 `sessionId` 的模型调用（例如审批判断）跟随发起会话的开关；开启时按调用方插件名写入 `sessions/<plugin>/`，识别不到写 `_unknown`。
- DSH 的 `llm/stream` 只暴露内部请求单；实际 HTTP 请求依赖 provider 是否使用全局 `fetch`。
