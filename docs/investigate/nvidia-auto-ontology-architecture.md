# 开源项目架构深度调研：NVIDIA Auto-Ontology

## 1. 项目定位与工程概览
* **核心解决的问题**：从企业已有的关系型数据库元数据、数据样本与历史查询（以及对话转录文本）中自动生成业务本体（Ontology / Semantic Layer）初稿，经专家治理认证后，通过 MCP、REST API 与 Web UI 向 AI Agent 提供可信的业务概念映射、关联路径与指标计算逻辑，从根源上提升 Text-to-SQL 与智能分析的准确性与可解释性（见 `README.md`、`docs/architecture.md`）。
* **技术栈与核心依赖**：
  * **后端核心（`pyproject.toml` -> `auto-ontology-server` v1.4.0）**：Python 3.12（`>=3.12,<3.14`）、FastAPI + Uvicorn（Web 服务）、SQLAlchemy Core 2.0 + Alembic + Psycopg3（无 ORM 关系型存储与迁移）、`langchain-core` / `langchain-openai` / `langchain-nvidia-ai-endpoints` / `openai`（LLM 与 Embedding 调用，**未使用 LangGraph 或 LlamaIndex/Ray**）、`langchain-postgres`（pgvector 向量检索）、`sqlglot[c]`（Cython 编译加速的 SQL AST 解析、方言转换与校验）、Pydantic v2（结构化输出与 DTO）、Pandas / NumPy、`hvac`（HashiCorp Vault 凭据管理）、`apache-ossie-nvidia-auto-ontology`（Apache Ossie 语义模型双向转换），以及 13 种数仓驱动（`databricks-sql-connector[pyarrow]`、`snowflake-connector-python`、`trino`、`pyhive`、`google-cloud-bigquery`、`oracledb`、`duckdb`、`pyheavydb`、`mysql-connector-python`、可选 `pyodbc`/`azure-identity` 与 `kumo-relational-client`）。
  * **独立 MCP 服务（`mcp/pyproject.toml` -> `auto-ontology-mcp`）**：Python `>=3.11`、`fastmcp`（`>=3.2.4,<4`）、`httpx`、`pydantic`（零数据库驱动依赖，纯 HTTP 客户端代理）。
  * **前端与网关（`frontend/package.json`）**：TypeScript 5、Next.js 16 + React 19、Better Auth（Session / SSO / API Key / OAuth & MCP 鉴权）、Prisma 7（仅管理 `frontend` Schema 下的用户与配置表）、Graphology + Sigma.js + D3-Force（本体语义图谱可视化）。
* **核心目录结构与入口**：
  1. `auto_ontology/dal/`（核心入口：`schema.py -> METADATA`、`session.py -> store`）：基于 SQLAlchemy Core 的数据访问层，定义了物理目录层、结构化语义本体层、对话知识图谱层及治理审计层的全部 PostgreSQL 表结构与图遍历查询。
  2. `auto_ontology/ingestion_service/` & `auto_ontology/catalog/`（核心入口：`auto_ontology/ingestion_service/__main__.py -> app`、`ingest.py -> run_ingest`、`auto_ontology/catalog/ingest.py -> ingest_catalog`）：独立运行于 `:3002` 的元数据抽取与后台调度服务，负责周期性（24h）或按需抽取外部数据源 Schema、主外键与查询历史，执行 PII 检测与增量向量化。
  3. `auto_ontology/semantic/`（核心入口：`compile.py -> run_semantic_compilation`、`pipeline.py -> compile_semantic_layer`、`visit_enter.py -> process_table`）：本体自动构建（Semantic Compilation）核心引擎，包含单表数据采样剖析、LLM 术语/外键抽取，以及跨表 Term Family 识别、Semantic FK 验证与 SQL 指标衍生。
  4. `auto_ontology/retrieval/`（核心入口：`text_to_sql/react/agent.py -> ReactSQLAgent`、`text_to_sql/react/loop.py -> run_episode`、`entity_coverage/`）：本体消费与推理引擎，实现无前置 Schema 注入的 ReAct Text-to-SQL 循环、目录与语义混合检索（`react/catalog.py -> retrieve`）、确定性 SQL 校验（扇出检测、空结果探针）及可回答性评估。
  5. `auto_ontology/server/` & `mcp/auto_ontology_mcp/`（核心入口：`auto_ontology/server/__main__.py -> create_app`、`mcp/auto_ontology_mcp/server.py` & `tools.py -> CURATED`）：运行于 `:3001` 的后端业务与管理 REST API（术语治理、认证、Ossie YAML 导入导出、Chat 子进程池）及运行于 `:3003` 的只读 FastMCP Server。

---

## 2. 本体 Schema 定义与核心抽象（映射终极文档第 2 章）
* **本体表达形式**：
  代码中采用**三层同构表达**，未使用 OWL/RDF 或外部图数据库 schema，而是以关系型表 + 强类型 Pydantic/YAML 承载图结构：
  1. **持久化存储层**：PostgreSQL 上的 SQLAlchemy Core 表定义（`auto_ontology/dal/schema.py -> METADATA`），严格区分**实体表**（无双下划线，如 `term`、`column_attribute`、`sql_attribute`）与**关联边表**（含唯一双下划线 `__`，如 `table__term`、`column__has_attribute`、`column__semantic_fk`）。此外针对非结构化对话转录单独定义了 `conversation_node` 与 `conversation_edge`。
  2. **LLM 交互 DTO 层**：Pydantic v2 `BaseModel`（`auto_ontology/semantic/models.py -> RawTableTermsResult`、`FkHitSelection`、`SqlAttributeExtractionResult` 及 `auto_ontology/utils/llm_invoke.py -> StrictLLMOutputModel`）。
  3. **模型交换 DSL 层**：原生 YAML 模型（`auto_ontology/server/model_interchange/schemas.py -> AutoOntologyModelDocument`）以及通过 `ossie_nvidia_auto_ontology` 双向转换的 **Apache Ossie** 标准 YAML（`semantic_model.yaml`、`ontology.yaml`、`mapping.yaml`）。

  **关键片段 1：存储层核心本体与关系表定义（`auto_ontology/dal/schema.py`）**
  ```python
  # 业务概念（Entity / Concept）
  term = Table(
      "term", METADATA, _id(),
      Column("name", Text, nullable=False),
      Column("description", Text, nullable=True),
      Column("source", Text, nullable=False, server_default=text("'semantic'")),
      Column("synonyms", ARRAY(Text), nullable=True),
      _certified("name_certified"), _certified("description_certified"),
      Column("generation_status", Text, nullable=False, server_default=text("'generated'")),
      UniqueConstraint("name", "source", name="uq_term_name_source"),
  )

  # 语义外键关系（Column -> 目标 Term 的主键 ColumnAttribute）
  column__semantic_fk = Table(
      "column__semantic_fk", METADATA,
      Column("column_id", Text, ForeignKey(catalog_column.c.id, ondelete="CASCADE"), primary_key=True),
      Column("attribute_id", Text, ForeignKey(column_attribute.c.id, ondelete="CASCADE"), primary_key=True),
      Column("use_in_join_paths", Boolean, nullable=False, server_default=text("true")),
      Column("method", Text, nullable=True),          # declared | llm_pick | value_confirmed | value_match | meaning_judged | extension_key
      Column("containment", Float, nullable=True),    # 外键值在目标主键中的包含率
      Column("join_verified", Boolean, nullable=True),# 真实 SQL JOIN 是否返回行
      Column("rationale", Text, nullable=True),
  )
  ```

  **关键片段 2：YAML 交换格式最小结构（对应 `auto_ontology/server/model_interchange/schemas.py -> AutoOntologyModelDocument`）**
  ```yaml
  data_layer:
    databases:
      - id: "db-uuid"
        dialect: "postgres"
        schemas:
          - id: "schema-uuid"
            name: "sales"
            database_name: "wwi"
            tables:
              - id: "tbl-orders"
                name: "orders"
                pk: ["order_id"]
                columns:
                  - { id: "col-oid", name: "order_id", type: "integer", is_unique: true }
                  - { id: "col-cid", name: "customer_id", type: "integer" }
  semantic_layer:
    terms:
      - id: "term-order"
        name: "Order"
        description: "Customer purchase order"
        represents: ["tbl-orders"]
        columns_attributes:
          - { id: "attr-oid", name: "Order ID", column_id: "col-oid" }
    semantic_fks:
      - column_id: "col-cid"
        column_attribute_id: "attr-cust-id"
        use_in_join_paths: true
        method: "value_confirmed"
        join_verified: true
    sql_attributes:
      manual:
        - id: "sqlattr-rev"
          name: "Net Revenue"
          term_id: "term-order"
          sql: "SELECT SUM(sales.order_lines.extended_price) FROM sales.order_lines"
  ```

* **抽象层次覆盖**：
  * **是否包含静态语义层（Entity / Property / Relation）？** **是**。
    * 结构化域（`auto_ontology/dal/schema.py`）：`term` 表示业务实体/概念（含 `synonyms` 同义词、所属 `term_family`）；`column_attribute`（通过 `column_attribute__term` 唯一归属一个 `term`）表示实体属性；`column__semantic_fk`（物理外键列指向目标实体的主键属性）与 `table__join` / `column__join` 共同构成跨实体的语义关系网络（由 `auto_ontology/dal/terms.py -> find_term_link_path` 和 `dal/attributes.py -> find_join_path` 还原为多跳路径）。预留了 `text_attribute` 表但当前【代码中未体现】写入逻辑（`schema.py` 注释明确说明仅占位）。
    * 对话非结构化域（`auto_ontology/dal/schema.py -> conversation_node` / `conversation_edge`）：节点划分 8 种 `CONVERSATION_NODE_KINDS`（`object`, `fact`, `preference`, `event`, `state`, `target`, `proposed`, `request`），边划分双层：`knowledge`（开放词表业务关系如 `built_with`）与 `semantic`（受控演进关系：`supersedes`, `contradicts`, `precedes`, `refines`, `unrelated`）。
  * **是否包含逻辑/指标计算层？** **是**。
    * 通过 `sql_attribute`（挂载在特定 `term` 下的可复用派生指标/过滤 SQL 片段，区分 `manual`、`sql` 历史挖掘、`table` 单表衍生、`bridgeTable` 桥接表聚合四种来源，见 `auto_ontology/dal/schema.py -> sql_attribute`）、`custom_analysis`（独立治理的完整 SQL 分析查询定义）以及 `pql_analysis`（面向 KumoRFM 图预测的 Predictive Query Language 定义，`auto_ontology/retrieval/kumo/`）实现指标与预测逻辑封装。
  * **是否包含行动层（Action / Function / 写回机制）？** **否，【代码中未体现】**。
    * 代码库仅面向**只读分析与语义检索**（MCP Server 在 `AGENTS.md` 与 `mcp/auto_ontology_mcp/tools.py` 中明确设计为只读；数据库连接器 `auto_ontology/connectors/base.py -> SQLDatabase` 仅用于元数据内省、采样探针与 `SELECT` 查询）。在 `skills/nvidia-ontology-management/references/publication.md` 中也明确声明：系统不提供向业务源库执行业务 Action、状态变更或任意分析结果行写回（Writeback）的引擎或接口。

* **与数据表的映射方式**：
  * **核心面向结构化数仓表（DDL/物理表/视图），同时实验性支持对话转录（Transcripts），尚未支持通用非结构化文档（PDF/Word 等【代码中未体现】）**。
  * **具体绑定机制**（`auto_ontology/dal/schema.py`）：
    1. **概念到表（N:M，默认倾向 1:1）**：通过 `table__term`（`REPRESENTS` 边）将物理表 `catalog_table.id` 绑定到业务概念 `term.id`。
    2. **属性到列**：通过 `column__has_attribute`（`HAS_ATTRIBUTE` 边）将物理列 `catalog_column.id` 绑定到 `column_attribute.id`，同时 `column_attribute` 冗余记录 `source_column` 与 `table_id` 构成五元组唯一合并键 `uq_column_attribute_merge_key`。
    3. **关系到列**：外键列不生成自身的 `HAS_ATTRIBUTE`，而是通过 `column__semantic_fk`（`SEMANTIC_FK` 边）从源表外键 `catalog_column.id` 指向被引用表主键对应的 `column_attribute.id`。
    4. **指标到表/列血缘**：通过 `sqlglot` 解析 `sql_attribute` 和 `custom_analysis` 的 SQL AST（`auto_ontology/catalog/sql_parse.py`、`auto_ontology/dal/sql_attribute_reviews.py -> record_review`），写入 `sql_query` -> `sql_query__table` / `sql_query__column` 建立到物理表和列的精确血缘绑定。

---

## 3. 本体构建流水线与 LLM 机制（映射终极文档第 3 章）
* **端到端构建链路**：
  项目包含两条构建流水线，其中**主链路为结构化数仓语义编译流水线**，辅以**对话图谱构建流水线**：
  1. **阶段一：物理目录抽取与同步（Catalog Ingest，`auto_ontology/ingestion_service/ingest.py -> run_ingest` -> `auto_ontology/catalog/ingest.py -> ingest_catalog`）**
     * **数据输入**：通过 `SQLDatabase` 连接器从目标库抽取 `tables`、`columns`、声明的 `pks`、`fks` 以及引擎查询历史 `queries`（如 Snowflake `QUERY_HISTORY`）。
     * **预处理与 Diff 入库**：`auto_ontology/catalog/write.py -> populate_tabular_data` 对比已有 `catalog_*` 表进行 Schema/Table/Column 增删改同步，并用 `sqlglot` 解析历史 SQL 提取 `column__join` / `column__union` 边（`catalog/sql_parse.py -> populate_queries`）。
     * **PII 识别与增量向量化**：若开启 `pii_detection_enabled`，先走正则/列名规则，再对存疑列调用 `REASONING` LLM 打上 PII 标签（`auto_ontology/pii_detection/service.py -> detect_and_tag_pii`）；最后 `auto_ontology/utils/catalog_embed_sync.py -> sync_catalog_embeddings` 仅对文本发生变化的表和列增量生成向量并 `COPY` 写入 `vdb.data_objects_layer`。
  2. **阶段二：单表语义编译（Per-table Pass，`auto_ontology/semantic/pipeline.py -> compile_semantic_layer` -> `visit_enter.py -> process_table`，3 线程并发，按规范表名顺序串行提交 ` _OrderedCommitQueue`）**
     * **数据采样与剖析（SQL）**：`calculate_columns_profiling` 执行 `SELECT * ... LIMIT 1000`（自动排除 PII 列），计算唯一性（`distinct_ratio >= 0.95`）、Top-5 常见值、低基数枚举列的 `SELECT DISTINCT` 探针（`<=25`）、全表空列 `COUNT` 校验以及日期存储格式推断（`semantic/date_format.py -> infer_date_format`）。
     * **外键候选与桥接表识别（LLM）**：`semantic/fk_suggester.py -> suggest_potential_foreign_keys` 结合采样特征识别隐式外键、隐式主键、无意义列（`is_not_useful`）及多对多关联表（`is_junction_table`），并对疑似键列探查最小 20 个升序唯一值（`probe_ascending_distinct_values`）。
     * **列描述、Term 抽取与同义词提取（LLM）**：`semantic/deterministic.py -> fill_missing_column_descriptions` 补全缺失列描述；`semantic/term_extractor.py -> extract_term` 生成业务 Term、属性友好显示名（Display Name）及显式同义词；可选执行单表衍生指标提取（`semantic/sql_attribute_extractor.py -> extract_sql_attributes`）。
     * **有序落库与向量化**：`dal/terms.py -> upsert_table_term` 与 `dal/attributes.py -> merge_column_attribute` 写入 Postgres，并通过 `semantic/embed.py -> SemanticEmbedder` 写入 `vdb.semantic_layer`。
  3. **阶段三：跨表语义对齐与指标编译（Cross-table Pass，`auto_ontology/semantic/compile.py -> _run_semantic_compilation`）**
     * **多套表族识别（规则）**：`semantic/term_families.py -> resolve_term_families` 基于表名前缀（如 `OLD_*` / `NEW_*`）、列名 Jaccard 相似度（`>=0.8` 或镜像边 `>=0.5`）和镜像关联边识别同构表族。
     * **扩展表降级（Embedding + LLM）**：`semantic/extension_tables.py -> resolve_extension_tables` 识别 1:1 共享主键的扩展表。
     * **语义外键消解与数据校验（Embedding + LLM + SQL）**：`semantic/semantic_fk.py -> resolve_semantic_fks` 链接外键列到目标主键 `ColumnAttribute`，并用真实数据包含率与 `JOIN` 探针校验，随后 `select_semantic_fk_join_defaults` 为多路径表对选出默认关联边。
     * **未匹配外键回挂（LLM）**：`semantic/unmatched_fks.py -> attach_unmatched_fk_columns` 将未能匹配目标的外键列回挂为所属表 Term 的普通属性。
     * **SQL 指标与桥接表指标生成（AST 规则 + LLM + Reranker）**：`semantic/sql_attribute_suggester.py -> suggest_sql_attributes` 从历史 SQL 挖掘派生指标；`semantic/bridge_tables.py -> build_bridge_tables_sql_attributes` 为桥接表生成聚合指标并用 `RERANK` 模型选择归属 Term。
     * **属性终态描述与标签规则重放**：`semantic/attribute_descriptions.py -> describe_column_attributes` 结合完整外键与表族上下文生成一句话属性描述；最后重放全局打标规则（`ingestion_service/rules.py -> replay_rules`）。
  *(注：针对上传的对话转录，`auto_ontology/conversations/semantic/pipeline.py -> populate_conversation_graph` 实现了独立的 `分窗 -> LLM 图抽取 -> 原文引证校验 -> 实体合并 -> 主体归属 -> 属性键对齐与状态覆写边推导 -> 语义关系裁决 -> 节点与单跳路径双索引向量化` 流水线。)*

* **构建模式**：
  属于 **“数据库元数据与样本驱动的自动抽取 + 人工/外部标准模型（Ossie/原生 YAML）混合引导”** 模式：
  * 冷启动时无需预定义本体 Schema，直接由数据库物理 DDL、采样值与查询历史自底向上自动生成本体初稿（`auto_ontology/semantic/compile.py`），并在 `semantic/domain.py -> load_domain_summary` 中自动归纳全局领域摘要（`DomainSummary`）反向注入单表抽取 Prompt。
  * 同时支持人工预定义或外部导入 Schema：可通过 `POST /api/model/import`（`auto_ontology/server/model_interchange/service.py`）直接导入人工编写的 Auto-Ontology YAML 或 Apache Ossie 语义模型，也可在 UI/REST API 手工创建/修改 Term、SqlAttribute 和 CustomAnalysis；后续自动编译会跳过已有 Term 的表，保留人工定义。

* **LLM 核心交互设计**：
  * **核心 Prompt 策略**：
    * **Prompt 分布**：全局系统提示词位于 `auto_ontology/semantic/prompts/system_prompt.txt`，各阶段专用 Prompt 内聚在对应模块顶部常量中，如 `semantic/term_extractor.py -> _SYSTEM` / `_SYNONYM_SYSTEM`、`semantic/fk_suggester.py`、`semantic/semantic_fk.py -> _SYSTEM_PROMPT` / `_VALUE_SYSTEM_PROMPT` / `_MEANING_SYSTEM_PROMPT`、`conversations/semantic/extract.py`。
    * **强结构化输出机制（Structured Outputs / Guided JSON / Function Calling）**：统一封装在 `auto_ontology/utils/llm_invoke.py -> safe_invoke_with_structured_output` 中，适配不同模型网关：
      1. 对 NVIDIA NIM 托管端点（`ChatNVIDIA`），直接绑定顶层 `guided_json=schema.model_json_schema()` 并强制关闭推理思考 `chat_template_kwargs={"enable_thinking": False}`（防止混合推理模型耗尽 Token 预算导致返回空 JSON，见 `_invoke_guided_json`）。
      2. 对 OpenAI 兼容端点（`ChatOpenAI`），使用默认的 `with_structured_output(schema)`（JSON Schema `response_format`）。
      3. 对 Anthropic/Claude 模型（`_is_claude`），自动切换为 `method="function_calling", tool_choice=None` 并重排 `SystemMessage` 置顶以规避网关缓存 TTL 冲突。
      4. **自愈校验与清洗**：所有输出 Schema 设置 `ConfigDict(extra="forbid")`（或继承 `StrictLLMOutputModel` 剥离模型泄露的 `$FUNCTION_NAME` 等伪字段）；当触发 Pydantic `ValidationError` 时，第 1 次重试会将具体校验错误信息追加为 `SystemMessage` 让模型自我修正，若第 2 次仍失败则重置为干净上下文重试（共 3 次），彻底失败时在 Term 抽取层降级生成标记为 `generation_status='fallback'` 的确定性占位 Term（`term_extractor.py -> _fallback_result`）。

    **关键片段 3：Term 抽取核心 Prompt 与结构化调用（`auto_ontology/semantic/term_extractor.py` & `utils/llm_invoke.py`）**
    ```python
    # auto_ontology/semantic/term_extractor.py
    _SYSTEM = """\
    You propose business Terms for a relational table and assign candidate columns \
    to each Term with user-friendly display labels.

    Rules:
    1. Strongly prefer ONE Term per table. A second Term is warranted ONLY when the \
    table is a true junction between two unrelated entities. Never split a single \
    entity into separate Terms for its core fields versus its metadata, lifecycle, \
    or audit fields — those all belong to the same Term. If in doubt, use one Term.
    2. Term names must be user-friendly with spaces between words (e.g. Purchase Order, \
    not purchase_orders or PurchaseOrder).
    3. Assign EVERY candidate column to exactly one Term. For each assignment return \
    source_column exactly as given and a display_name — a user-friendly ColumnAttribute \
    label with spaces between words (e.g. Order Date, Total Amount).
    4. Do not propose IS_A, PART_OF, or ROLE relationships.
    5. If the table name contains a word that indicates it is a variant of another table \
    (e.g. ARC, ARCHIVE, HIST, HISTORY, STAGING, DELETED, TEMP), prefix every display_name \
    with a qualifying word derived from that suffix \
    (e.g. PEOPLE_ARC → "Archived Is Sales Person", ORDERS_HIST → "Historical Total Amount")."""

    # auto_ontology/utils/llm_invoke.py -> _invoke_guided_json
    response = llm.bind(
        guided_json=schema.model_json_schema(),
        chat_template_kwargs={"enable_thinking": False},
    ).invoke(messages)
    return schema.model_validate_json(text)
    ```

  * **实体对齐与消歧（Entity Resolution）**：
    代码中针对**结构化表模型**和**非结构化对话图谱**分别实现了严谨的混合消歧机制（融合了**向量相似度 + 规则/词法包含 + 真实 SQL 数据探针 + 二次 LLM 校验**）：
    1. **结构化概念冲突与同构表族隔离**：
       * 同名 Term 冲突消解（`auto_ontology/dal/terms.py -> upsert_table_term`）：全局强制 `(name, source)` 唯一，不同表若抽出同名 Term，按规范提交顺序自动追加物理全限定名后缀消歧（如 `Order` -> `Order (wwi.sales.orders_archive)`），绝不盲目把两张物理表静默合并到同一 Term。
       * 同构副本识别（`auto_ontology/semantic/term_families.py -> detect_term_families`）：纯确定性图与集合算法（列集合 Jaccard + 镜像 FK/Join 边证据数 `>=3`）区分新旧迁移表族（如 `OLD_*` vs `NEW_*`），禁止跨表族错误连边。
       * 语义外键多级对齐与防巧合校验（`auto_ontology/semantic/semantic_fk.py -> resolve_semantic_fks`）：`pgvector` 向量召回候选主键属性 -> LLM 初选（`FkHitSelection`） -> **升序唯一值包含率校验**（`semantic/fk_values.py -> containment`）及与随机平移整数/诱饵文本列的概率显著性对比（`_beats_chance`，需超出随机碰撞 3 倍） -> **真实库 `JOIN` 返回非空行验证**（`_join_returns_rows`） -> 若目标主键为稠密自增整数（覆盖率 `>=0.9`）且列名无共享词根，强制触发**屏蔽数据值的纯语义二次 LLM 复核**（`FkMeaningJudgement`）。
    2. **对话图谱实体对齐与状态消歧**：
       * 实体合并（`auto_ontology/conversations/semantic/consolidate.py -> plan_merges`）：仅合并同类型 `object` 实体（保护 `Timestamp` 和 `Subject` 不合并），要求**同时满足**词集合包含关系（`_shares_a_name`，如 `"API module"` $\subseteq$ `"API integration module"`，排除单字词防误并）与名称向量余弦相似度 `>= 0.90`，做单链聚类（Union-Find），若开启 `conversation_verify_enabled` 还由 LLM 二次审核合并计划（`audit.py -> review_merges`）。
       * 同名异物拆分与属性修订消歧（`conversations/semantic/pipeline.py -> _disambiguate`、`keys.py -> reconcile_keys`、`derive.py -> derive_edges`）：对齐同一主体下的 `attribute_key`，按发言轮次与时间锚点自动推导 `supersedes`（新值覆盖旧值）或 `contradicts`（未解决矛盾）语义边。

* **Human-in-the-loop（人工介入）机制**：
  * **人工审核与认证（Certification）**：数据库 Schema 在 `catalog_database`、`catalog_schema`、`catalog_table`、`catalog_column`、`term`（`name_certified`, `description_certified`）、`column_attribute`（`certified`）和 `sql_attribute`（`certified`）上均内建了布尔认证标记（`auto_ontology/dal/schema.py`），并在 `dal/terms.py -> term_certification_expr` 聚合计算出每个 Term 的 `certified` / `partial` / `pending` 状态供前端 UI 和检索展示。
  * **Schema 漂移失效检测（Review Baselines）**：人工认证 `ColumnAttribute` 或 `SqlAttribute` 时，系统在事务内拍下物理表/列/类型绑定快照（`column_attribute_review_binding` 与 `sql_attribute_review`，含 `sqlglot` 规范化 SQL 的 SHA-256 `expression_hash`，见 `auto_ontology/dal/sql_attribute_reviews.py -> record_review`）。当源库后续重新抽取发生删列或类型不兼容变更时，`catalog/ingest.py -> _flag_incompatible_reviews` 会自动将认证状态标记为 `incompatible`（漂移失效），并在 ReAct 查询阶段拦截失效的已认证 SQL。
  * **人工编辑保护与 AI 辅助建议**：UI 与 REST API（`/api/terms`、`/api/sql-attributes`、`/api/metadata`、`/api/exploration`）支持人工增删改术语、同义词、描述、SQL 指标、语义外键默认路径及业务提示词/术语表（`Settings -> Semantic Input`），保存时实时触发重嵌入（Re-embed），且重编译时保护已认证的描述不被覆盖（`dal/terms.py:653`）。同时提供 `description_suggestion` 字段及 `server/sql_attributes/description_suggester.py` 供人工采纳。
  * **置信度阈值过滤**：系统未对 Term 生成设置连续概率置信度滑块【代码中未体现通用置信度分数过滤】，而是采用**确定性验证门控**（例如 `column__semantic_fk` 记录 `method`、`containment`、`vector_distance`、`join_verified`，未通过 `JOIN` 验证的推断外键直接丢弃；LLM 生成失败的 Term 显式标记 `generation_status = 'fallback'` 供人工排查）。

---

## 4. 存储架构、大数据集成与演进机制（映射终极文档第 2 & 4 章）
* **底层存储选型**：
  * **All-in-PostgreSQL 架构（关系型数据库 + `pgvector` 向量扩展 + `pg_trgm` 三元组全文索引）**，**未使用** Neo4j / NebulaGraph / ArangoDB 等专用图数据库，也未使用 Milvus / Qdrant 等外部向量库。
  * **具体 Storage Adapter 实现**：
    1. **关系与图结构存储适配器**：`auto_ontology/dal/session.py -> PostgresStore`（通过 `store()` 单例暴露），底层基于 SQLAlchemy Core + `psycopg` 连接池，承载全部元数据、语义本体节点与关联边表，并在 `auto_ontology/dal/terms.py -> _link_path_bfs` 与 `dal/attributes.py -> find_join_path` 中用 Python 侧维护 `visited` 集合的分层 SQL BFS 实现多跳图遍历（规避递归 CTE 在高入度中心节点上的指数级路径爆炸）。
    2. **向量存储适配器**：`auto_ontology/vdb/postgres.py -> PostgresVDB`，底层封装 `langchain_postgres.PGVectorStore`（v2 API）。写入路径绕过 ORM，采用 `psycopg` 原生 `COPY ... FROM STDIN` 批量流式写入（Upsert 模式通过 `CREATE TEMP TABLE ... ON COMMIT DROP` + `INSERT ... ON CONFLICT (langchain_id) DO UPDATE` 实现，且用 `uuid5` 保证记录 ID 幂等）。针对 2048 维 Embedding 超出 pgvector `vector` 类型 2000 维 HNSW 索引上限的底层限制，`_create_vector_index` 自动将列类型 `ALTER` 为 `halfvec(2048)`（float16）并建立 `USING hnsw (embedding halfvec_cosine_ops)` 索引。在 `vdb` Schema 下隔离出 5 个 Collection（`auto_ontology/vdb/__init__.py`）：`data_objects_layer`、`semantic_layer`、`conversation`、`conversation_semantic`、`1hop_pathes`。
    3. **凭据存储适配器（可选）**：`auto_ontology/connectors/vault.py`，对接 HashiCorp Vault 存储数据源连接凭据。

* **大数据生态集成度**：
  * **查询与元数据侧支持主流云数仓与湖仓查询引擎，计算导入侧为单机多线程服务（非分布式引擎作业）**：
  * **已实现的数仓/大数据连接器**（`auto_ontology/connectors/registry.py -> CONNECTOR_REGISTRY`）：
    * **Spark SQL / Iceberg 湖仓生态**：通过 **`KyuubiDatabase`**（`auto_ontology/connectors/kyuubi.py`，基于 `pyhive` + Thrift SASL/TLS 连接 Apache Kyuubi / HiveServer2，源码注释明确用于查询底层挂载的 **Apache Iceberg** Catalogs，支持 Starfleet SSA OAuth 自动续期与异步轮询超时取消）、**`DatabricksDatabase`**（`connectors/databricks.py`，支持 Arrow 云端拉取、Unity Catalog SSO OAuth 令牌交换以按登录用户权限执行 SQL，即间接支持 Databricks **Delta Lake** 表）以及 **`TrinoDatabase`**（`connectors/trino.py`，支持联邦查询湖仓目录）。
    * **云数仓与 OLAP / RDBMS**：Snowflake（`snowflake.py`）、Google BigQuery（`bigquery.py`）、ClickHouse（`clickhouse.py`）、Microsoft Fabric Warehouse/Lakehouse（`fabric.py`，可选依赖）、HeavyDB（`heavydb.py`）、DuckDB（`duckdb.py`）、Oracle（`oracle.py`）、PostgreSQL（`postgres.py`）、MySQL（`mysql.py`）、SQLite（`sqlite.py`）。
  * **未集成的组件**：**【代码中未体现】** 原生对接 Apache Flink、Apache Kafka 流式消费、原生 HMS（Hive Metastore Thrift 直连，仅通过 Kyuubi/Trino SQL 间接访问）或直接解析底层 Parquet/Iceberg/Delta 文件元数据；本体抽取与编译进程本身运行在单实例 FastAPI 服务（`ingestion_service`）的 Python `ThreadPoolExecutor` 中，**【代码中未体现】** 提交为 Spark / Ray / Flink 分布式批处理作业。

* **Schema 演进与增量更新**：
  * **源数据新增/变更时的增量能力**：**支持物理目录 Diff 同步与增量表级本体编译，但局部关系与对话图谱存在重建限制**：
    1. **Catalog 层增量 Diff**（`auto_ontology/catalog/write.py -> populate_db` / `populate_fks`）：定时（每 24h，`DataScheduler`）或手动触发重新抽取时，按 Schema/Table/Column 对比存量记录进行增删改；外键通过 `last_seen` 时间戳清理源库已删除的外键约束；`utils/catalog_embed_sync.py -> sync_catalog_embeddings` 通过 `PostgresVDB.fetch_rows_for_diff` 仅对文本或 Embedding 模型发生变化的节点增量重算向量并清理过期向量。
    2. **本体层表级增量编译**（`auto_ontology/semantic/pipeline.py -> compile_semantic_layer`）：通过 `fetch_all_tables_without_term(database_name)` 筛选**尚无 Term 的新增表**进行编译，已有 Term 的表（含人工编辑成果）直接跳过保留。**局限点**：若已有表仅新增/修改了若干列，单表 Term 提取阶段不会自动重跑该表（需手工调整或调用 `ingestion_service/ingest.py -> reset_semantic_layer_and_recompile` 按库/全局清空语义层重建）；且每次编译跨表阶段都会重新评估 `select_semantic_fk_join_defaults`（`docs/architecture.md:190` 明确指出手工关闭某条 `use_in_join_paths` 在下次编译时会被重选覆盖）。
    3. **对话图谱层**：不支持单轮对话增量追加构图，`conversations/semantic/pipeline.py -> _write_graph` 每次对单个 `conversation_id` 采用全量替换（`semantic_store.replace_graph`）并按 ID 清理旧节点与路径向量。
  * **本体版本管理（Versioning）或回滚机制**：**无数据库内建的多版本快照/分支回滚引擎【代码中未体现】，依赖外部 YAML 导出文件与审计基线实现受控回滚**：
    1. 数据库自身的表结构通过 `alembic/`（`auto_ontology/dal/schema_version.py -> require_current_schema`）做严格版本校验；编译运行历史仅在 `semantic_compilation_history` 记录起止时间与 `succeeded`/`failed` 状态，不保存历史本体快照。
    2. 指标/属性级变更基线：`sql_attribute_review` 和 `column_attribute_review` 仅保留**最后一次认证时**的绑定快照用于检测源库 Schema 漂移，不支持一键回退旧定义。
    3. 模型级导入导出回滚：通过 `POST /api/model/export` 与 `POST /api/model/import`（`auto_ontology/server/model_interchange/service.py`）将指定数据库范围的完整本体导出为带物理 UUID（`imported_id`）的 Auto-Ontology YAML 或 Apache Ossie 压缩包，配合外部 Git 及 SHA-256 校验作为发布与回滚制品（该流程记录在 `skills/nvidia-ontology-management/references/publication.md`，且导入过程通过 `_serialized_model_import` 使用进程锁 + PostgreSQL `pg_try_advisory_lock(0x414F494D)` 保证跨进程串行事务安全，冲突时返回 HTTP 409 `ModelImportConflictResponse` 并整体回滚）。

---

## 5. 上层应用赋能与检索查询（映射终极文档第 5 章）
* **对外暴露接口**：
  * **REST API（OpenAPI 3.1）**：由前端网关（`:3000/api/*`，负责 Better Auth 会话、`x-api-key` 令牌鉴权与 RBAC 权限校验，见 `docs/openapi/auto-ontology-api.json` 共 87 个公开端点）反向代理至后端 FastAPI（`:3001/api/*`，`auto_ontology/server/__main__.py`），问答接口 `POST /api/chat/completions` 采用 SSE（Server-Sent Events）流式返回思考步骤、SQL 与结果集。
  * **MCP Server（Agent Tool）**：`mcp/auto_ontology_mcp/` 基于 `FastMCP` 暴露在 `:3003/mcp`（支持 Streamable HTTP 及 OAuth 登录态透传），从 OpenAPI 精选白名单暴露 **9 个只读语义工具**（`mcp/auto_ontology_mcp/tools.py -> CURATED` + `chat.py` + `readiness.py`）：`check_readiness`、`search_terms`、`get_term`、`get_term_columns`、`get_term_sql_attributes`、`get_sql_attribute`、`describe_table`、`check_answerable`、`ask_question`。
  * **Agent Skills（面向 Coding Agent 的工作流规范）**：`skills/` 目录下提供 `nvidia-ontology-setup`、`nvidia-ontology-management`、`nvidia-ontology-query` 三套标准技能包。
  * **GraphQL / 独立轻量客户端 Python SDK**：**【代码中未体现】**（`auto-ontology-server` 本身可作为 Python 包安装供内部评测框架 `auto-ontology-eval` 调用，但未提供独立的外部轻量 Python Client SDK 或 GraphQL 接口）。

* **查询与推理机制**：
  上层 QA / Data Agent 通过 **ReAct 多步自主工具调用循环 + 混合检索（向量语义 + 三元组子串 + 关系图单步/多跳路径扩展） + 确定性 SQL 执行与防错围栏** 消费本体（`auto_ontology/retrieval/text_to_sql/react/loop.py -> run_episode`）：
  1. **零前置 Schema 注入的 ReAct 循环**：`REASONING` 模型启动时不塞入全库 DDL（仅携带 `Settings -> Semantic Input` 中的全局术语表和自定义提示词），在预算内（默认最多 `24` 次工具调用、`10` 次 `run_sql`，见 `react/config.py`）自主迭代调用工具：
     * **`retrieve`（混合检索 + 图遍历扩展，无内部 LLM 调用，`react/catalog.py -> retrieve`）**：
       * *向量语义检索*：通过 `pgvector` 在 `vdb.semantic_layer` 中检索 `Term`、`ColumnAttribute`、`SqlAttribute`、`CustomAnalysis`；对于未被语义层覆盖的纯外键列或连接表，自动回退检索 `vdb.data_objects_layer`（`_uncovered_physical_hits`）。
       * *词法/标识符子串检索*：通过 PostgreSQL `pg_trgm` GIN 索引执行 `fetch_global_search`（`ILIKE '%token%'`），精准召回向量容易漏掉的代码型字段名或反引号引用的标识符。
       * *图谱单步展开与多跳 Join 路径规划*：将命中的 Term/Attribute 展开为底层物理表、列描述、采样值、日期格式、近似副本表（Siblings 行数对比）及可复用的 `SqlAttribute` SQL 定义；同时调用 `dal/attributes.py -> find_join_path` 在语义外键图上通过 BFS 自动计算**新召回表与已展示表之间的最短合法 JOIN 路径**一并返回给模型。
       * *多模态检索目的*：`purpose="information"` 直接基于本体元数据用自然语言回答“有哪些表/某个指标怎么定义”而无需跑 SQL；`purpose="conversation"`（`retrieval/conversation/`）在对话节点、单跳关系路径（`1hop_pathes`）与原始轮次三个向量集合上做多路由检索并结合 `supersedes` 边过滤过期状态。
     * **`run_sql` & `submit`（SQL 生成与多层确定性围栏校验，`react/run_sql.py`、`fanout.py`、`empty_result.py`）**：
       * **目录与可见性校验**：用 `sqlglot` 解析生成的 SQL，校验表名/列名是否存在于目标库 Catalog（拼写错误时给出最近似真实列名建议），**拒绝查询任何未曾被 `retrieve` 召回展示过的物理表**，并拦截已被标记为 `incompatible`（源库 Schema 漂移）的认证 SQL。
       * **Join 扇出放大检测（Fanout Check，`react/fanout.py`）**：当 SQL 包含聚合计算且单列 JOIN 命中采样证明存在重复值的非唯一键列时，自动退回给模型要求修正聚合粒度。
       * **空结果过滤探针（Empty-Result Check，`react/empty_result.py`）**：当带过滤条件的查询返回 0 行时，自动拆解最多 4 个 `WHERE` 过滤条件单独探测数据库真实存储值，将不匹配的过滤项与真实样本反馈给模型重写。
       * **后置答案数值一致性校验（可选 `TEXT_TO_SQL_REACT_ANSWER_SYNTHESIS=true`，`react/answer_synthesis.py` & `answer_numbers.py`）**：由 `NON_REASONING` 模型根据真实执行结果行合成自然语言回答，并用确定性数值核对器检查回答引用的数字是否源自结果行或其合计/占比/差值，防止幻觉数字。
     * **`predict`（可选图机器学习预测，`react/predict.py` & `retrieval/kumo/`）**：当开启 `kumo_prediction_enabled` 时，将 `retrieve` 召回的关联表数据（上限 `KUMO_MAX_TABLES=20`）构建为关系图发送至外部 KumoRFM 服务，由 `NON_REASONING` 模型生成 PQL 完成预测类问题。
  2. **轻量前置可回答性门控（`check_answerable`）**：`auto_ontology/retrieval/entity_coverage/` 先抽取出问题中的业务实体，通过 `pgvector` + `CandidateRetrievalAgent` 匹配语义属性与非 PII 样本值，在不执行 SQL 的前提下计算本体覆盖率得分（0~1），供外部 Agent 决定是否先向用户追问澄清。

---

## 6. 工程成熟度与局限性评估（映射终极文档第 5 & 6 章）
* **性能与扩展性瓶颈**：
  1. **海量表/百万级实体下的编译吞吐瓶颈**：语义编译运行在单节点 `ingestion_service` 内，单表阶段固定 `_WORKERS = 3`（`auto_ontology/semantic/pipeline.py:29`），跨表外键消解固定 `_WORKERS = 2`（`semantic/semantic_fk.py:117`），且全局并发 LLM 请求默认受信号量 `SEMANTIC_LLM_MAX_INFLIGHT = 6` 限制（`semantic/compile.py:39`）。每张表需经历采样 SQL、外键识别、列描述、Term 提取、同义词提取、跨表外键消解、属性描述等多次 LLM 往返（源码注释实测单库仅 FK 消解阶段即可超过 300s，`compile.py:117`），面对数千张宽表或万级概念时首次编译耗时将达数小时级，且无法水平分片扩展到多台 Ingestion Worker（调度器为进程内单例）。
  2. **重度探针查询对源数仓的负载压力**：低基数列的 `SELECT DISTINCT <col> LIMIT 26`、全空列排查的 `SELECT COUNT(*) ...`（每 500 列一批全表扫描，`visit_enter.py:507`）以及语义外键校验中的跨表 `JOIN` 存在性探针和包含率统计，在分区裁剪缺失的超大表（如十亿行级 Hive/Iceberg/BigQuery 表）上可能触发高成本全表/全列扫描（尽管设计了 120s 超时与连续 3 次失败熔断器 `_SamplingCircuitBreaker`）。
  3. **对话图谱构建的内存与 $O(N^2)$ 复杂度瓶颈**：`conversations/semantic/consolidate.py -> plan_merges` 在单进程内存中对同类型实体做两两余弦相似度与词集合包含比较（二次方复杂度），且 `_forget_vectors`（`conversations/semantic/pipeline.py:773`）在重建时逐个 ID 循环建立 `psycopg` 短连接执行 `DELETE`，当单篇文档/对话抽取节点达数万至百万级时，内存驻留、两两比对与逐条删向量会成为明显瓶颈。
  4. **Kumo 预测的数据拉取瓶颈**：`predict` 工具会将相关物理表行拉取到后端内存再传输至外部 KumoRFM 服务（硬上限 `KUMO_MAX_TABLES=20`，超出内存/表数预算直接拒绝执行）。

* **生产级特性完备度**：
  * **重试机制与容错降级（高）**：`auto_ontology/utils/llm_invoke.py` 针对 `429`/`503`/超时/连接重置实现了指数退避 + 随机抖动重试、Pydantic 校验错误自愈重试，以及 `NON_REASONING` 失败自动回退至 `REASONING` 模型；数仓采样实现了按库隔离的 `_SamplingCircuitBreaker` 熔断器（`visit_enter.py:199`）；编译失败支持生成 `fallback` 占位 Term 且单表异常不中断整库后续跨表流程（`TableCompilationError`）。
  * **并发控制与事务安全（较高）**：使用 `limit_inflight` 动态信号量控制 LLM 扇出；使用 `_OrderedCommitQueue` 保证并行编译下的确定性命名归属；模型导入采用线程锁 + Postgres 会话级 Advisory Lock（`0x414F494D`）保证跨 Worker 串行化；语义层重置采用 `_reset_lock` 严格串行化“暂停调度器 -> 等待排空 -> 删除 -> 重编译”（`ingestion_service/ingest.py:242`）；Chat 问答采用独立预热子进程池（`server/chat/worker.py`）以支持通过 OS `SIGTERM`/`SIGKILL` 硬中断阻塞在 C 扩展层（psycopg/httpx）的查询任务。
  * **断点续传（中等）**：Catalog 向量同步按 Chunk 边算边写，中途失败保留已写向量；表级编译天然以“是否已存在关联 Term”作为检查点，重启后自动续跑未编译的表；对话图谱后台构建通过 `conversation_upload` 表上的 `build_heartbeat_at` 与 `build_claimed_at` 租约机制支持 Worker 崩溃后接管重跑（但单个对话内部需从头跑）。
  * **日志监控与可观测性（中偏弱）**：全链路具备极其详尽的结构化耗时与阶段台账日志（如 `_step` 上下文计时、对话图谱 `_Ledger` 阶段增减表、`vdb.sql` 慢语句计时）以及 `/api/health` 探针和 `semantic_compilation_history` 状态表；但**【代码中未体现】** Prometheus 指标暴露或 OpenTelemetry 分布式链路追踪集成。
  * **单元测试覆盖率（极高）**：仓库内包含 **252 个测试文件**（后端 `auto_ontology/` 下 237 个 `test_*.py`、独立 `mcp/` 下 7 个、前端 `frontend/` 下 8 个 Vitest 测试），并配备 GitHub Actions 门禁强制校验 Ruff、Pytest、前端构建及 OpenAPI 规范（`docs/openapi/*.json`）零漂移同步。

* **核心局限性与硬编码假设**：
  1. **历史 SQL 使用率排序存在已知“冻结 Bug”**：在 `auto_ontology/semantic/sql_attribute_suggester.py -> _usage_score`（第 69-118 行）中，函数被**硬编码为恒返回 `0.0`**（源码注释明确标注 `Known bug, preserved on purpose`：历史上写入端属性名 `count_{month}_{year}` 与读取端正则 `count_monthly_YYYY_MM` 从未匹配，为保持重构行为一致暂未启用 `total_counter` 排序），导致系统仅按字典序截取每个 Term 的前 10 条 SQL 表达式，而非真正最高频的核心业务指标。
  2. **本体结构强绑定关系型表粒度，缺乏高层抽象**：Prompt 硬性规定倾向“一表一 Term”且**明确禁止生成 `IS_A`、`PART_OF` 或 `ROLE` 等经典本体层级/继承关系**（`semantic/term_extractor.py:67`）；Apache Ossie 导出转换器还强制要求一个 Term 只能投影到单张主表（`_project_terms_onto_one_table` 会丢弃同一 Term 关联的其他表属性，`model_interchange/service.py:161`）。
  3. **硬编码单模态向量维度与内部无鉴权假设**：`PostgresVDB` 默认硬编码 `vector_size=2048`（对应 `nvidia/nemotron-3.5-embed-1b`）并强制转换为 `halfvec`（`vdb/postgres.py:351, 453`），更换不同维度的 Embedding 模型必须全量清空重建向量表；此外 `:3001` 后端完全信任网关透传的 `x-auto-ontology-user-id` 请求头，`:3002` Ingestion Service 自身完全无鉴权，强依赖私有网络隔离。
  4. **二次开发改造成本最高的模块**：
     * **若要扩展支持非结构化文档（PDF/Wiki/研报）并与结构化表做跨模态本体融合**：当前结构化本体表（`term` / `column_attribute` / `column__semantic_fk`）与对话图谱表（`conversation_node` / `conversation_edge`）在 Schema、VDB Collection 与检索路径上是**完全割裂的两套平行体系**，打通统一跨模态实体层需重构 `auto_ontology/dal/schema.py` 及 `retrieval/text_to_sql/react/catalog.py`。
     * **若要将单机语义编译改造为分布式大数据作业（Spark/Ray）或接入外部图数据库**：`auto_ontology/dal/` 中超过 2000 行的精巧 PostgreSQL 方言 SQLAlchemy Core 查询（大量依赖 PG 特有的 `ARRAY`、`JSONB`、`pg_trgm`、`ON CONFLICT`、`halfvec`）与 `auto_ontology/semantic/` 各编译阶段深度耦合，替换底层存储或拆分无状态分布式算子的改造成本极高。

---

## 7. 终极文档“对比矩阵”速填卡片

| 维度 | 评估结论（每项不超过 30 字） |
| :--- | :--- |
| **核心定位** | 面向数仓 Text-to-SQL 的自动语义本体与治理平台 |
| **大数据生态集成度** | 中：支持 Kyuubi/湖仓 SQL 查询，无分布式构建与流 |
| **冷启动与维护成本** | 低：元数据+样本自动生成初稿，支持漂移检测与增量表编译 |
| **对 AI Agent 赋能效果** | 强：暴露只读 MCP，内置混合检索、Join 规划与校验 |
| **最大亮点（可借鉴点）** | 向量+值包含率+真实 JOIN 验证推断外键；全 PG 架构 |
| **最大短板（避坑点）** | 强绑定一表一概念无继承、无行动写回层、单机编译吞吐受限 |
