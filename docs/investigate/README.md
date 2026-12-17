# Auto Ontology 中文源码图谱

[知识图谱](knowledge-graph.json) 和 [源码讲解](code-lessons.json) 基于 `learn` 分支的 [`e1e8dc0e`](https://github.com/Code-Eat-Rabbit/auto-ontology/commit/e1e8dc0e9997c7dcc763d8943575f41f389d070a)。图谱覆盖全仓扫描纳入的 1,330 个文件，分为 10 个架构层、73 个功能分组。另有一份[架构调研报告](nvidia-auto-ontology-architecture.md)可对照阅读。

## 从一次查询读起

假设用户问“上月各地区的净收入是多少？”若一笔订单有多条退款记录，直接连接再汇总可能把订单金额算上好几遍。图谱中的 10 步导览用这个例子串起业务口径、表关系与 SQL 校验。下面的入口可以直接在 GitHub 上阅读。

| 想弄清的问题 | 先读这里 | 重点看什么 |
| --- | --- | --- |
| 系统从哪里知道有哪些表和列？ | [目录摄取](../../auto_ontology/catalog/ingest.py) | `ingest_catalog` 怎样将连接器返回的元数据写入目录 |
| 哪个字段或公式代表净收入？ | [关系模型](../../auto_ontology/dal/schema.py) · [语义编译](../../auto_ontology/semantic/compile.py) | 对照 `term`、`column_attribute`、`sql_attribute` 与它们的关联表 |
| 谁来确认退款和入账规则？ | [术语界面](../../frontend/components/termsPage/TermsView.tsx) · [术语接口](../../auto_ontology/server/terms/router.py) | 追踪专家如何查看、编辑和认证定义 |
| 提问时如何传递身份和结果？ | [网关](../../frontend/app/api/chat/completions/route.ts) · [聊天服务](../../auto_ontology/server/chat/router.py) | 对照权限判断和 SSE 事件流 |
| 如何发现重复计数？ | [ReAct 循环](../../auto_ontology/retrieval/text_to_sql/react/loop.py) · [查询检查](../../auto_ontology/retrieval/text_to_sql/react/run_sql.py) · [连接扇出](../../auto_ontology/retrieval/text_to_sql/react/fanout.py) | 对比试运行的风险提示和提交时的检查 |
| 外部智能体如何复用这条路径？ | [MCP 服务](../../mcp/auto_ontology_mcp/server.py) · [问答工具](../../mcp/auto_ontology_mcp/chat.py) | 跟踪 `ask_question` 如何整理答复、SQL 和结果行 |

## 在本地打开交互图谱

图谱里的源码路径都相对于仓库根目录。安装 Understand Anything 后，在全新检出的仓库根目录运行以下命令。已有本地图谱时，请用独立检出目录打开此快照，避免混用不同版本的文件。

```sh
mkdir .ua && cp docs/investigate/knowledge-graph.json docs/investigate/code-lessons.json .ua/
```

在同一目录调用 `/understand-dashboard`。从导览开始，或搜索 `run_semantic_compilation`、`table__term`、`run_episode`。18 个导览文件提供按行讲解，其余 1,312 个文件提供概览。

## 如何解读关系

- `imports` 表示文件导入，`calls` 表示静态分析识别到的调用，`tested_by` 从被测文件指向测试文件。
- `defines_schema` 指向 SQLAlchemy 声明的表。沿 `reads_from` 和 `writes_to` 可以定位使用这些表的函数。
- 扫描使用技能默认规则，跳过依赖目录、锁文件和部分静态资源。动态调用和模板生成的关系可能不完整。源码行号以生成快照时的提交为准。
