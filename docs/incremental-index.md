# 文档增量发布

## 更新一份文档

登录管理端，打开文档列表，选择已有文档进入工作台，点击「上传新版本」。列表页的普通上传仍然新建独立文档，同名文件不会互相覆盖。

- 默认重新解析这一份文件，请在解析完成后确认策略并构建索引。
- 已发布文档可勾选「沿用线上策略自动发布」。同格式文件会复用发布时的父子切块策略，经策略校验后自动排队构建。自动提交失败可在任务日志中查看原因，并从工作台手动重试。
- 展开「查看发布记录」查看新增、移除、复用和新算向量的数量。修改一块计为移除一个旧引用和新增一个新引用。重复段落保留各自页码与位置。切换索引只切换检索版本，不覆盖当前上传的文件。
- 删除文档立即停止检索。后台清理关联索引。保留原件、解析文件和审计记录，另行按存储策略处置。

## 运行条件

在已有 StarAgent MySQL 业务表、MinIO、Kafka、rag-tools 和管理端登录配置上运行。MySQL DSN 需要 `parseTime=true`。配置解析队列 `kafka.topic` 和 `kafka.groupId`，可用 `indexTopic`、`indexGroupId` 指定独立的构建队列。对象存储配置使用 `endpoint`、`accessKey`、`secretKey`、`bucket_name`。配置文件中的本地账号和密钥请留在本地。

在 `server` 目录运行 `go run ./cmd/chat`。服务启动时幂等执行 [001_incremental.sql](../server/migrations/001_incremental.sql) 和 [002_parent_split.sql](../server/migrations/002_parent_split.sql)，只新增辅助表。数据库账号需要建表权限。旧文档可按原生效任务继续查询，首次更新时读取该文件计算指纹。未记录资产键的历史分块首次构建时需要生成资产。历史发布面板从本功能上线后的首次成功发布开始记录。

默认使用 MySQL 已发布的检索文本做子串匹配，不调用向量模型。可按需配置环境变量启用以下后端。

| 环境变量 | 用途 |
| --- | --- |
| `STARAGENT_ES_URL` | Elasticsearch 根地址，启用全文检索，服务会创建 `staragent-assets-v1` |
| `STARAGENT_ES_API_KEY` | 可选的 Elasticsearch API Key |
| `STARAGENT_PG_DSN` | PostgreSQL 连接串，使用 pgvector 扩展和 `staragent_assets` 表 |
| `STARAGENT_EMBED_URL` | OpenAI 兼容的完整 embeddings 接口 URL |
| `STARAGENT_EMBED_KEY` | 可选的向量服务令牌 |
| `STARAGENT_EMBED_MODEL` | 向量模型标识 |
| `STARAGENT_EMBED_DIM` | 模型实际返回的向量维数 |
| `STARAGENT_EMBED_VERSION` | 同名模型更新时修改此值，隔离旧缓存 |

向量模式同时要求 PG 连接串、模型名称、URL 和维数。仅向获准处理文档的服务发送文本。配置两种外部后端后，检索交替合并全文与向量候选，按当前发布版本和知识库过滤，按需扩大候选集，每个后端最多取 3000 个。pgvector 使用精确余弦检索。历史候选过多时可能返回不足请求数量的结果。

模型、目标后端组合及输入模板共同确定索引命名空间。变更这些配置会使旧外部索引不再匹配，需先在独立环境构建和验证对应文档，再将查询切到该配置。迁移或外部数据丢失时不要仅重启空的外部库并继续使用旧缓存，应恢复配套数据或更换命名空间重新构建。所有服务实例须使用一致配置。

## 接口

所有 `/manage/` 接口使用 POST 并携带管理员登录返回的 `Authorization: Bearer <token>`。雪花 ID 使用字符串。

1. `/manage/document/page/query` 接受 `pageNo`、`pageSize` 和 `keyword`。`/manage/document/detail/query` 接受 `documentId`，返回 `revision`、`lastIndexTaskId` 和 `releases`。
2. `/manage/document/upload` 接收 multipart 文件 `file` 与 JSON 文件 `meta`。新版上传的示例如下。`baseRevision` 传工作台读取到的文件版本字符串，防止旧页面覆盖新版。可用 `metadataJson` 传 JSON 字符串，内容相同时只更新元数据。相同内容返回 `unchanged=true`，不会自动重试已失败的索引任务，需在工作台重试构建。

```json
{"knowledgeBaseId":"42","documentId":"127","baseRevision":"1","autoBuild":true}
```

3. `/manage/knowledge/search` 接受 `{"knowledgeBaseId":"42","query":"报销","limit":10}`。结果包含文档、发布任务、分块 ID、标题路径、页码和原文。应用接入时统一使用 `document.Service.Search`，避免直接读取仍含预发布或保留版本的外部索引。
4. `/manage/document/index/activate` 接受 `{"documentId":"127","taskId":"301","expectedTaskId":"402"}`。仅允许切换到同文档、同配置的成功发布，且预期线上任务必须仍在生效。
5. `/manage/document/delete` 接受 `{"documentId":"127"}`。删除后不会再返回该文档的检索结果。

## 父子两级复用

文件内容变化时，仍会解析该文件并生成本次的父块。父块级 LLM 切分如已启用也会执行。随后进行两次独立判断。

1. **父块能否沿用旧的子切分结果**。构建任务读取本篇文档当前生效任务的父块指纹和子块文本。指纹包含章节路径、父块正文、有序的子切分输入、切块步骤和参数，使用模型时还包含模型配置及提示词信息。同名切块模型升级时应调整 `model.split_version`。页码和数据库 ID 不参与指纹。命中后跳过该父块的子切分流水线，通过父块内的输入序号绑定新版来源和页码。旧发布没有指纹时正常切分并在成功发布时保存指纹。
2. **子块能否沿用向量**。所有子块都按照实际向量输入再次查找资产。父块变化后，新切出的子块仍可能命中。反过来，向量模型变更时，即使父块可以复用切分，向量仍需按新配置计算。

工作台发布记录中的「父块切分复用」表示跳过子切分的父块数与父块总数。`nexus_agent_parent_split` 仅保存每个父块的指纹、子块对应的输入序号和命中标志。文本来自原有分块表。切分记录与父子块在同一事务中发布并随所属任务清理。

## 两版共用向量的例子

| MySQL 构建任务 | 该任务引用的向量 ID | 分块含义 |
| --- | --- | --- |
| T1 | A、B | A 公司简介，B 报销上限 500 元 |
| T2 | A、C | A 公司简介，C 报销上限 1000 元 |

pgvector 共保存 A、B、C 三行。假设一次召回了 B、C、A，MySQL 会按当前任务清单和候选 ID 一起筛选。当 `last_index_task_id=T1` 时只保留 B、A，切换到 T2 后只保留 C、A。即使 A 的向量相同，引用位置也是从当前任务的子块记录中读取。切换期间外部候选排名可能受历史向量影响，查询会扩大候选范围。旧向量在保留期内可供回滚。

## 计算范围和故障恢复

- 上传按稳定文档 ID 和文件 SHA-256 去重。子块资产键包含文档 ID、索引配置和实际向量输入（章节路径加正文），不含页码或序号。保留期内相同键复用，跨文档隔离。
- 每次发布保留完整父子块清单和来源块 ID。只对未缓存的唯一输入调用向量服务并写入外部索引。MySQL 一次事务提交分块、资产、差异统计、任务状态和生效指针。构建失败不改变生效指针。
- 每分钟检查已提交但超过五分钟没有进度且没有在执行的任务，补投 Kafka。按文档加锁并检查终态，业务失败由工作台重试。每分钟清理过期资产，保留最近五次成功发布及当前生效版本。清理失败会再次尝试。
- 现有 Go 服务没有对话检索、GraphRAG、RAPTOR 或回答缓存的实现。本功能提供检索接口和分块来源记录，不生成这些附加产物。

## 验证

在 `server` 运行 `go test ./...` 和 `go vet ./...`。集成测试必须使用一次性测试库，MySQL 需预置知识库、文档、任务、策略、解析块及父子块基础表。设置 `STARAGENT_TEST_MYSQL`，可再设置 `STARAGENT_TEST_PG` 和 `STARAGENT_TEST_ES`，运行 `go test ./internal/platform/mysql -count=1 -v`。测试使用替代的文件存储、消息投递、解析器和向量模型，实际执行数据库查询、外部索引写入、检索、回滚及清理。

在 `vue` 运行 `npm run test:unit -- --maxWorkers=4 --minWorkers=1` 和 `npm run build`。
