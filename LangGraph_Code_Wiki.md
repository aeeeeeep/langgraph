# LangGraph Code Wiki

> **项目**: LangGraph — 构建有状态、多参与者 LLM 应用的框架
> **版本**: langgraph 1.2.0a7 | langgraph-checkpoint 4.1.0a4 | langgraph-sdk 0.3.14
> **语言**: Python 3.10+
> **构建系统**: Hatchling
> **许可证**: MIT

---

## 目录

1. [项目总览](#1-项目总览)
2. [模块架构](#2-模块架构)
3. [核心模块: langgraph](#3-核心模块-langgraph)
   - 3.1 [Pregel 运行时引擎](#31-pregel-运行时引擎)
   - 3.2 [Graph 图定义层](#32-graph-图定义层)
   - 3.3 [Channel 通道系统](#33-channel-通道系统)
   - 3.4 [Functional API (func)](#34-functional-api-func)
   - 3.5 [Stream 流式系统](#35-stream-流式系统)
   - 3.6 [Managed 托管值](#36-managed-托管值)
   - 3.7 [Runtime 运行时上下文](#37-runtime-运行时上下文)
   - 3.8 [Config 配置系统](#38-config-配置系统)
   - 3.9 [Internal 内部工具模块](#39-internal-内部工具模块)
   - 3.10 [Types 与 Constants](#310-types-与-constants)
   - 3.11 [Errors 错误体系](#311-errors-错误体系)
4. [预构建模块: langgraph-prebuilt](#4-预构建模块-langgraph-prebuilt)
5. [检查点模块: langgraph-checkpoint](#5-检查点模块-langgraph-checkpoint)
6. [持久化后端](#6-持久化后端)
7. [SDK 模块: langgraph-sdk](#7-sdk-模块-langgraph-sdk)
8. [CLI 模块: langgraph-cli](#8-cli-模块-langgraph-cli)
9. [模块间依赖关系](#9-模块间依赖关系)
10. [模块使用方式](#10-模块使用方式)

---

## 1. 项目总览

LangGraph 是一个基于 **Pregel 计算模型** 的框架，用于构建可组合、可扩展、可并行化的有状态 LLM 工作流。项目采用 **Monorepo** 结构，核心库和周边工具拆分为多个独立发布包。

### 核心设计理念

| 概念 | 说明 |
|------|------|
| **StateGraph** | 以共享状态为核心的图定义模式，节点通过读写状态通信 |
| **Pregel** | 基于 Google Pregel 的 BSP (Bulk Synchronous Parallel) 执行引擎 |
| **Channel** | 状态管理单元，支持多种聚合策略（LastValue / BinOp / Topic / Delta） |
| **Checkpoint** | 持久化快照机制，支持时间旅行、中断恢复、人机协作 |
| **Functional API** | 基于 `@task` / `@entrypoint` 装饰器的函数式编程接口 |

### 技术栈

- **核心依赖**: `langchain-core` (Runnable 体系), `pydantic` (数据校验), `xxhash` (哈希)
- **序列化**: `ormsgpack` (msgpack), `orjson` (JSON)
- **HTTP**: `httpx` (SDK/CLI)
- **CLI**: `click`
- **数据库**: `psycopg` (Postgres), `sqlite3` (SQLite)
- **缓存**: `redis` (可选)

---

## 2. 模块架构

```
langgraph-monorepo/
├── libs/
│   ├── langgraph/          # 核心库 — Pregel 引擎、图定义、通道、流式
│   ├── prebuilt/           # 预构建 — ToolNode、React Agent、验证器
│   ├── checkpoint/         # 检查点基类 — BaseCheckpointSaver、BaseStore、BaseCache、序列化
│   ├── checkpoint-postgres/ # Postgres 持久化后端
│   ├── checkpoint-sqlite/  # SQLite 持久化后端
│   ├── checkpoint-conformance/ # 检查点一致性测试套件
│   ├── sdk-py/             # Python SDK — 异步/同步客户端
│   └── cli/                # CLI 工具 — 部署、构建、开发
├── examples/               # 示例 Notebook
└── docs/                   # 文档
```

### 分层架构图

```
┌──────────────────────────────────────────────────────┐
│                    应用层 (Examples)                   │
├──────────────────────────────────────────────────────┤
│  CLI (langgraph-cli)  │  SDK (langgraph-sdk)         │
├──────────────────────────────────────────────────────┤
│          预构建层 (langgraph-prebuilt)                 │
│   ToolNode │ create_react_agent │ ValidationNode      │
├──────────────────────────────────────────────────────┤
│              核心库 (langgraph)                        │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌─────────┐ │
│  │ Pregel   │ │ Graph    │ │ Channel  │ │ Stream  │ │
│  │ Engine   │ │ Builder  │ │ System   │ │ System  │ │
│  └──────────┘ └──────────┘ └──────────┘ └─────────┘ │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌─────────┐ │
│  │ Func API │ │ Runtime  │ │ Managed  │ │ Config  │ │
│  └──────────┘ └──────────┘ └──────────┘ └─────────┘ │
├──────────────────────────────────────────────────────┤
│           持久化层 (langgraph-checkpoint)              │
│  BaseCheckpointSaver │ BaseStore │ BaseCache │ Serde │
├──────────────────────────────────────────────────────┤
│           后端实现                                      │
│  Memory │ Postgres │ SQLite │ Redis                   │
└──────────────────────────────────────────────────────┘
```

---

## 3. 核心模块: langgraph

**包路径**: `libs/langgraph/langgraph/`
**PyPI**: `langgraph`
**核心依赖**: `langchain-core`, `langgraph-checkpoint`, `langgraph-sdk`, `langgraph-prebuilt`, `pydantic`, `xxhash`

### 3.1 Pregel 运行时引擎

**路径**: `langgraph/pregel/`

Pregel 是 LangGraph 的核心执行引擎，基于 Google Pregel 的 BSP (Bulk Synchronous Parallel) 模型。每个"超步"(superstep) 中，所有被触发的节点并行执行，然后统一写入通道，再进入下一个超步。

#### 关键类

| 类名 | 文件 | 职责 |
|------|------|------|
| `Pregel` | [main.py](file:///workspace/libs/langgraph/langgraph/pregel/main.py) | 核心图执行类，实现 `Runnable` 接口，提供 `invoke`/`stream`/`ainvoke`/`astream` 等方法 |
| `PregelNode` | [_read.py](file:///workspace/libs/langgraph/langgraph/pregel/_read.py) | 节点定义容器，封装 bound runnable、triggers、channels、writers |
| `ChannelRead` | [_read.py](file:///workspace/libs/langgraph/langgraph/pregel/_read.py) | 从通道读取状态值的 Runnable |
| `ChannelWrite` | [_write.py](file:///workspace/libs/langgraph/langgraph/pregel/_write.py) | 向通道写入值的 Runnable |
| `ChannelWriteEntry` | [_write.py](file:///workspace/libs/langgraph/langgraph/pregel/_write.py) | 写入条目，指定目标通道、值、mapper |
| `ChannelWriteTupleEntry` | [_write.py](file:///workspace/libs/langgraph/langgraph/pregel/_write.py) | 动态写入条目，通过 mapper 从输出中提取多个通道写入 |
| `PregelProtocol` | [protocol.py](file:///workspace/libs/langgraph/langgraph/pregel/protocol.py) | Pregel 图的抽象协议，定义 `stream`/`invoke`/`get_state` 等接口 |
| `StreamProtocol` | [protocol.py](file:///workspace/libs/langgraph/langgraph/pregel/protocol.py) | 流式协议，绑定流模式与回调 |
| `StreamToolCallHandler` | [_tools.py](file:///workspace/libs/langgraph/langgraph/pregel/_tools.py) | 工具调用流式回调处理器 |

#### Pregel 类核心属性

```python
class Pregel(Runnable):
    nodes: dict[str, PregelNode]        # 图中所有节点
    channels: dict[str, BaseChannel]     # 图中所有通道
    input_channels: str | list[str]      # 输入通道
    output_channels: str | list[str]     # 输出通道
    stream_channels: str | list[str]     # 流式输出通道
    stream_mode: StreamMode              # 默认流模式
    checkpointer: BaseCheckpointSaver    # 检查点保存器
    store: BaseStore                     # 键值存储
    cache: BaseCache                     # 缓存
    retry_policy: Sequence[RetryPolicy]  # 重试策略
    context_schema: type | None          # 上下文 schema
```

#### PregelNode 核心属性

```python
class PregelNode:
    channels: str | list[str]        # 输入通道
    triggers: list[str]              # 触发条件（哪些通道被写入时触发）
    mapper: Callable | None          # 输入变换函数
    writers: list[Runnable]          # 输出写入器列表
    bound: Runnable                  # 节点核心逻辑
    retry_policy: Sequence[RetryPolicy]  # 节点级重试策略
    cache_policy: CachePolicy | None     # 节点级缓存策略
    timeout: TimeoutPolicy | None        # 节点级超时策略
```

#### 执行流程关键函数

| 函数 | 文件 | 说明 |
|------|------|------|
| `_prepare_next_tasks` | [_algo.py](file:///workspace/libs/langgraph/langgraph/pregel/_algo.py) | 根据通道版本计算下一超步待执行的任务 |
| `_local_read` | [_algo.py](file:///workspace/libs/langgraph/langgraph/pregel/_algo.py) | 从通道中读取当前值 |
| `read_channels` | [_io.py](file:///workspace/libs/langgraph/langgraph/pregel/_io.py) | 读取所有输出通道的值 |
| `get_runnable_for_task` | [_call.py](file:///workspace/libs/langgraph/langgraph/pregel/_call.py) | 为任务构建可执行 Runnable |
| `get_runnable_for_entrypoint` | [_call.py](file:///workspace/libs/langgraph/langgraph/pregel/_call.py) | 为 entrypoint 构建可执行 Runnable |

#### 执行循环

Pregel 的执行遵循 BSP 模型：

1. **输入阶段**: 将输入写入 `input_channels`
2. **超步循环**:
   - `_prepare_next_tasks`: 根据通道更新确定哪些节点需要执行
   - 并行执行所有触发节点
   - 收集所有写入，更新通道
   - 检查中断条件
   - 保存检查点
3. **输出阶段**: 从 `output_channels` 读取最终结果

---

### 3.2 Graph 图定义层

**路径**: `langgraph/graph/`

#### 关键类

| 类名 | 文件 | 职责 |
|------|------|------|
| `StateGraph` | [state.py](file:///workspace/libs/langgraph/langgraph/graph/state.py) | 状态图构建器，定义节点、边、状态 schema |
| `CompiledStateGraph` | [state.py](file:///workspace/libs/langgraph/langgraph/graph/state.py) | 编译后的可执行状态图（继承自 `Pregel`） |
| `MessageGraph` | [message.py](file:///workspace/libs/langgraph/langgraph/graph/message.py) | 消息图，基于消息列表的状态图快捷方式 |
| `MessagesState` | [message.py](file:///workspace/libs/langgraph/langgraph/graph/message.py) | 内置消息状态 TypedDict，包含 `messages: Annotated[list, add_messages]` |
| `BranchSpec` | [_branch.py](file:///workspace/libs/langgraph/langgraph/graph/_branch.py) | 条件分支规范 |
| `StateNode` | [_node.py](file:///workspace/libs/langgraph/langgraph/graph/_node.py) | 状态节点定义 |
| `StateNodeSpec` | [_node.py](file:///workspace/libs/langgraph/langgraph/graph/_node.py) | 状态节点规格说明 |

#### StateGraph 核心 API

```python
class StateGraph(Generic[StateT, ContextT, InputT, OutputT]):
    def __init__(self, state_schema, context_schema=None, input_schema=None, output_schema=None)

    def add_node(self, node_name, action, /, *, retry=None, cache=None, timeout=None,
                 error_handler=None) -> Self
    def add_edge(self, start_key, end_key) -> Self
    def add_conditional_edges(self, source, path, path_map=None) -> Self
    def set_entry_point(self, node_name) -> Self
    def set_finish_point(self, node_name) -> Self
    def compile(self, *, checkpointer=None, store=None, cache=None, interrupt_before=None,
                interrupt_after=None, context_schema=None) -> CompiledStateGraph
```

#### add_messages 函数

```python
def add_messages(left: list, right: list) -> list
```

消息列表的 reducer 函数，支持：
- 追加新消息
- 通过 ID 合并/更新已有消息
- 通过 `RemoveMessage` 删除消息

---

### 3.3 Channel 通道系统

**路径**: `langgraph/channels/`

Channel 是 LangGraph 状态管理的核心抽象。每个通道定义了值的存储方式和更新聚合策略。

#### 通道类型一览

| 通道类 | 文件 | 聚合策略 | 说明 |
|--------|------|----------|------|
| `BaseChannel` | [base.py](file:///workspace/libs/langgraph/langgraph/channels/base.py) | 抽象 | 通道基类，定义 `get`/`update`/`checkpoint`/`from_checkpoint` 接口 |
| `LastValue` | [last_value.py](file:///workspace/libs/langgraph/langgraph/channels/last_value.py) | 替换 | 只保留最新值，多节点同时写入会报错 |
| `LastValueAfterFinish` | [last_value.py](file:///workspace/libs/langgraph/langgraph/channels/last_value.py) | 替换(延迟) | 类似 LastValue，但在 finish 后才更新 |
| `BinaryOperatorAggregate` | [binop.py](file:///workspace/libs/langgraph/langgraph/channels/binop.py) | 二元聚合 | 使用 reducer 函数聚合多个更新（如 `operator.add`） |
| `Topic` | [topic.py](file:///workspace/libs/langgraph/langgraph/channels/topic.py) | 追加+消费 | 发布-订阅模式，值被消费后清除 |
| `EphemeralValue` | [ephemeral_value.py](file:///workspace/libs/langgraph/langgraph/channels/ephemeral_value.py) | 替换+清除 | 临时值，每个超步结束后自动清除 |
| `AnyValue` | [any_value.py](file:///workspace/libs/langgraph/langgraph/channels/any_value.py) | 替换 | 接受任意类型值 |
| `UntrackedValue` | [untracked_value.py](file:///workspace/libs/langgraph/langgraph/channels/untracked_value.py) | 替换 | 不参与检查点追踪 |
| `DeltaChannel` | [delta.py](file:///workspace/libs/langgraph/langgraph/channels/delta.py) | 增量 | 仅存储增量更新，定期生成快照 |
| `NamedBarrierValue` | [named_barrier_value.py](file:///workspace/libs/langgraph/langgraph/channels/named_barrier_value.py) | 屏障 | 等待所有命名写入完成后才可用 |
| `NamedBarrierValueAfterFinish` | [named_barrier_value.py](file:///workspace/libs/langgraph/langgraph/channels/named_barrier_value.py) | 延迟屏障 | finish 后才触发的屏障 |

#### BaseChannel 核心接口

```python
class BaseChannel(Generic[Value, Update, Checkpoint], ABC):
    key: str                          # 通道标识
    typ: Any                          # 值类型

    @abstractmethod
    def get(self) -> Value             # 读取当前值

    @abstractmethod
    def update(self, values: Sequence[Update]) -> bool  # 更新值

    def checkpoint(self) -> Checkpoint  # 生成检查点快照

    @abstractmethod
    def from_checkpoint(self, checkpoint) -> Self  # 从检查点恢复

    def consume(self) -> bool           # 消费通知（Topic 用）
    def finish(self) -> bool            # 结束通知
    def copy(self) -> Self              # 深拷贝
```

#### 通道与 StateGraph 的映射

在 `StateGraph` 中，状态 schema 的每个字段自动映射为一个 Channel：

- `Annotated[type, reducer]` → `BinaryOperatorAggregate(reducer)`
- `type` (无 reducer) → `LastValue(type)`

---

### 3.4 Functional API (func)

**路径**: `langgraph/func/`

Functional API 提供了一种更简洁的函数式编程风格来定义 LangGraph 工作流，作为 `StateGraph` 的替代方案。

#### 关键组件

| 组件 | 说明 |
|------|------|
| `@task` | 装饰器，定义可并行化的任务，支持重试/缓存/超时策略 |
| `@entrypoint` | 装饰器，定义工作流入口点，返回 `Pregel` 图 |
| `entrypoint.final` | 数据类，解耦返回值与检查点保存值 |
| `_TaskFunction` | task 装饰器包装后的函数类，调用时返回 `SyncAsyncFuture` |

#### task 装饰器

```python
@task(name=None, retry_policy=None, cache_policy=None, timeout=None)
def my_task(x: int) -> int:
    return x + 1
```

- 调用 task 函数返回 `SyncAsyncFuture`，支持并行化
- 仅在 `entrypoint` 或 `StateGraph` 内部可调用
- 启用 checkpointer 时，输入/输出必须可序列化

#### entrypoint 装饰器

```python
@entrypoint(checkpointer=None, store=None, cache=None, context_schema=None,
            cache_policy=None, retry_policy=None, timeout=None)
def my_workflow(input_data, *, previous=None, runtime=None):
    return result
```

- 可注入参数: `config`, `previous`, `runtime`
- `previous`: 上一次同 thread_id 调用的返回值（需 checkpointer）
- `entrypoint.final`: 返回值与保存值分离

---

### 3.5 Stream 流式系统

**路径**: `langgraph/stream/`

#### 关键类

| 类名 | 文件 | 职责 |
|------|------|------|
| `StreamTransformer` | [_types.py](file:///workspace/libs/langgraph/langgraph/stream/_types.py) | 流转换器基类/协议 |
| `ProtocolEvent` | [_types.py](file:///workspace/libs/langgraph/langgraph/stream/_types.py) | 协议事件 |
| `StreamChannel` | [stream_channel.py](file:///workspace/libs/langgraph/langgraph/stream/stream_channel.py) | 流通道定义 |
| `GraphRunStream` | [run_stream.py](file:///workspace/libs/langgraph/langgraph/stream/run_stream.py) | 同步图运行流 |
| `AsyncGraphRunStream` | [run_stream.py](file:///workspace/libs/langgraph/langgraph/stream/run_stream.py) | 异步图运行流 |
| `SubgraphRunStream` | [run_stream.py](file:///workspace/libs/langgraph/langgraph/stream/run_stream.py) | 子图运行流 |
| `UpdatesTransformer` | [transformers.py](file:///workspace/libs/langgraph/langgraph/stream/transformers.py) | updates 模式转换器 |
| `CheckpointsTransformer` | [transformers.py](file:///workspace/libs/langgraph/langgraph/stream/transformers.py) | checkpoints 模式转换器 |
| `TasksTransformer` | [transformers.py](file:///workspace/libs/langgraph/langgraph/stream/transformers.py) | tasks 模式转换器 |
| `DebugTransformer` | [transformers.py](file:///workspace/libs/langgraph/langgraph/stream/transformers.py) | debug 模式转换器 |
| `CustomTransformer` | [transformers.py](file:///workspace/libs/langgraph/langgraph/stream/transformers.py) | custom 模式转换器 |
| `LifecycleTransformer` | [transformers.py](file:///workspace/libs/langgraph/langgraph/stream/transformers.py) | 生命周期转换器 |
| `SubgraphTransformer` | [transformers.py](file:///workspace/libs/langgraph/langgraph/stream/transformers.py) | 子图转换器 |

#### StreamMode 类型

```python
StreamMode = Literal["values", "updates", "checkpoints", "tasks", "debug", "messages", "custom"]
```

| 模式 | 说明 |
|------|------|
| `values` | 每步后输出完整状态值 |
| `updates` | 仅输出节点名和更新增量 |
| `custom` | 通过 `StreamWriter` 输出自定义数据 |
| `messages` | 逐 token 输出 LLM 消息 |
| `checkpoints` | 检查点创建事件 |
| `tasks` | 任务开始/完成事件 |
| `debug` | checkpoints + tasks 的调试组合 |

---

### 3.6 Managed 托管值

**路径**: `langgraph/managed/`

#### 关键类

| 类名 | 文件 | 职责 |
|------|------|------|
| `ManagedValue` | [base.py](file:///workspace/libs/langgraph/langgraph/managed/base.py) | 托管值抽象基类，定义 `get(scratchpad)` 接口 |
| `IsLastStep` | [is_last_step.py](file:///workspace/libs/langgraph/langgraph/managed/is_last_step.py) | 判断当前是否为最后一步的托管值 |

`ManagedValue` 是一种特殊的注入值，节点可以通过参数类型声明来请求获取，由 Pregel 运行时自动注入。

---

### 3.7 Runtime 运行时上下文

**路径**: `langgraph/runtime.py`

#### 关键类

| 类名 | 职责 |
|------|------|
| `Runtime` | 运行时上下文容器，捆绑 context、store、stream_writer、heartbeat、previous、execution_info 等 |
| `ExecutionInfo` | 执行元数据（checkpoint_id、task_id、thread_id、run_id 等） |
| `ServerInfo` | LangGraph Server 注入的元数据（assistant_id、graph_id、user） |
| `RunControl` | 运行控制面，支持协作式 drain（如 SIGTERM 优雅退出） |

#### Runtime 核心属性

```python
@dataclass
class Runtime(Generic[ContextT]):
    context: ContextT              # 静态上下文（如 user_id, db_conn）
    store: BaseStore | None        # 持久化键值存储
    stream_writer: StreamWriter     # 自定义流写入器
    heartbeat: Callable             # 心跳函数（刷新 idle_timeout）
    previous: Any                   # 上次调用的返回值
    execution_info: ExecutionInfo   # 执行元数据
    server_info: ServerInfo         # 服务端元数据
    control: RunControl             # 运行控制面
```

#### 辅助函数

| 函数 | 说明 |
|------|------|
| `get_runtime()` | 获取当前图运行的 Runtime 对象 |

---

### 3.8 Config 配置系统

**路径**: `langgraph/config.py`

#### 关键函数

| 函数 | 说明 |
|------|------|
| `get_config()` | 获取当前 Runnable 上下文的 `RunnableConfig` |
| `get_store()` | 从节点内部获取 Store 实例 |
| `get_stream_writer()` | 从节点内部获取 StreamWriter |

---

### 3.9 Internal 内部工具模块

**路径**: `langgraph/_internal/`

内部模块提供底层基础设施，不对外暴露。

| 文件 | 职责 |
|------|------|
| `_cache.py` | 缓存键生成默认逻辑 |
| `_config.py` | 配置合并、修补、检查点映射等工具函数 |
| `_constants.py` | 内部常量定义（CONFIG_KEY_*、通道名、特殊标记等） |
| `_fields.py` | Pydantic/TypedDict 字段解析，Annotated reducer 提取 |
| `_future.py` | SyncAsyncFuture 实现，支持同步/异步统一调用 |
| `_pydantic.py` | Pydantic model 创建工具 |
| `_queue.py` | AsyncQueue / SyncQueue 实现 |
| `_replay.py` | 回放相关工具 |
| `_retry.py` | 默认重试策略和重试判断逻辑 |
| `_runnable.py` | Runnable 适配层（coerce_to_runnable、RunnableCallable 等） |
| `_scratchpad.py` | PregelScratchpad — 节点执行期间的临时状态（interrupt 计数、resume 值等） |
| `_serde.py` | 序列化白名单构建和 checkpointer 应用 |
| `_timeout.py` | TimeoutPolicy 转换和超时处理 |
| `_typing.py` | MISSING 哨兵值、DeprecatedKwargs 等类型工具 |

---

### 3.10 Types 与 Constants

**路径**: `langgraph/types.py`, `langgraph/constants.py`

#### 核心类型 (types.py)

| 类型 | 说明 |
|------|------|
| `RetryPolicy` | 重试策略（initial_interval, backoff_factor, max_attempts, retry_on） |
| `TimeoutPolicy` | 超时策略（run_timeout, idle_timeout, refresh_on） |
| `CachePolicy` | 缓存策略（key_func, ttl） |
| `Interrupt` | 中断信息（value, id） |
| `Send` | 向指定节点发送消息/数据包（node, arg, timeout） |
| `Command` | 复合指令（update + resume + goto），支持跨图操作 |
| `StateSnapshot` | 状态快照（values, next, config, metadata, tasks, interrupts） |
| `StateUpdate` | 状态更新（values, as_node, task_id） |
| `PregelTask` | 任务描述（id, name, path, error, interrupts, state, result） |
| `PregelExecutableTask` | 可执行任务（name, input, proc, writes, config, triggers, retry_policy...） |
| `GraphOutput` | invoke 返回值容器（value, interrupts） |
| `Overwrite` | 绕过 reducer 直接覆写 BinaryOperatorAggregate 通道 |
| `StreamMode` | 流模式字面量类型 |
| `StreamWriter` | 自定义流写入回调类型 |
| `Durability` | 持久化模式（sync/async/exit） |
| `StreamPart` | v2 流式输出的联合类型 |

#### 公开常量 (constants.py)

| 常量 | 值 | 说明 |
|------|----|------|
| `START` | `"__start__"` | 图的起始虚拟节点 |
| `END` | `"__end__"` | 图的终止虚拟节点 |
| `TAG_NOSTREAM` | `"nostream"` | 禁用流式输出的标签 |
| `TAG_HIDDEN` | `"langsmith:hidden"` | 隐藏节点/边的标签 |

---

### 3.11 Errors 错误体系

**路径**: `langgraph/errors.py`

| 错误类 | 继承 | 说明 |
|--------|------|------|
| `GraphBubbleUp` | `Exception` | 图内部上浮异常基类 |
| `GraphInterrupt` | `GraphBubbleUp` | 图中断异常（由 `interrupt()` 触发） |
| `GraphDrained` | `GraphBubbleUp` | 图优雅退出（drain 请求） |
| `ParentCommand` | `GraphBubbleUp` | 子图向父图发送 Command |
| `GraphRecursionError` | `RecursionError` | 超出最大步数限制 |
| `InvalidUpdateError` | `Exception` | 无效的通道更新 |
| `NodeInterrupt` | `GraphInterrupt` | 已弃用，请使用 `interrupt()` |
| `NodeError` | `dataclass` | 节点错误上下文（node, error） |
| `NodeTimeoutError` | `Exception` | 节点超时错误 |
| `EmptyInputError` | `Exception` | 空输入错误 |
| `TaskNotFound` | `Exception` | 分布式模式下任务未找到 |

---

## 4. 预构建模块: langgraph-prebuilt

**包路径**: `libs/prebuilt/langgraph/prebuilt/`
**PyPI**: `langgraph-prebuilt`
**核心依赖**: `langgraph-checkpoint`, `langchain-core`

提供开箱即用的高级 API，简化常见 Agent 模式的构建。

### 关键组件

| 组件 | 文件 | 职责 |
|------|------|------|
| `ToolNode` | [tool_node.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/tool_node.py) | 工具执行节点，并行执行多个工具调用，支持状态注入和错误处理 |
| `create_react_agent` | [chat_agent_executor.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/chat_agent_executor.py) | 创建 ReAct 模式的聊天代理 |
| `ValidationNode` | [tool_validator.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/tool_validator.py) | 验证工具调用参数格式 |
| `ToolCallTransformer` | [_tool_call_transformer.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/_tool_call_transformer.py) | 工具调用转换器，将工具调用转换为标准格式 |
| `InjectedState` | [tool_node.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/tool_node.py) | 注入图状态的注解标记 |
| `InjectedStore` | [tool_node.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/tool_node.py) | 注入持久化存储的注解标记 |
| `ToolRuntime` | [tool_node.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/tool_node.py) | 工具运行时，继承自 `Runtime`，额外提供 `state`、`config`、`tool_call_id` |
| `tools_condition` | [tool_node.py](file:///workspace/libs/prebuilt/langgraph/prebuilt/tool_node.py) | 条件路由函数，判断 LLM 输出是否包含工具调用 |

### ToolNode 核心功能

```python
class ToolNode:
    def __init__(self, tools, *, name="tools", handle_tool_errors=True,
                 error_fn=default_error_fn, error_handler=None)

    def invoke(self, state, config=None)          # 同步执行
    async def ainvoke(self, state, config=None)   # 异步执行
```

- 自动从 `state["messages"]` 提取 `ToolCall`
- 并行执行多个工具调用
- 支持通过 `InjectedState` / `InjectedStore` 注入图状态和存储
- 支持工具返回 `Command` 进行状态更新和控制流
- 错误处理：可自定义错误消息或错误处理器

### ToolRuntime

`ToolRuntime` 继承自 `Runtime`，为工具提供运行时上下文：

```python
@dataclass
class ToolRuntime(Runtime):
    state: StateT                   # 当前图状态
    config: RunnableConfig          # 运行配置
    tool_call_id: str               # 当前工具调用 ID
```

### create_react_agent

```python
def create_react_agent(model, tools, *, prompt=None, state_schema=None,
                       state_modifier=None, tools_condition=None,
                       interrupt_before=None, interrupt_after=None,
                       debug=None, name=None) -> CompiledStateGraph
```

创建一个标准的 ReAct (Reason + Act) 代理图，包含：
- **Agent 节点**: 调用 LLM 决策
- **Tool 节点**: 执行工具调用
- **条件边**: 根据是否有工具调用决定路由

---

## 5. 检查点模块: langgraph-checkpoint

**包路径**: `libs/checkpoint/langgraph/`
**PyPI**: `langgraph-checkpoint`
**核心依赖**: `langchain-core`, `ormsgpack`

提供检查点（持久化快照）、存储（键值对）和缓存的基础接口与内存实现。

### 5.1 Checkpoint 检查点

**路径**: `langgraph/checkpoint/`

#### 关键类

| 类名 | 文件 | 职责 |
|------|------|------|
| `BaseCheckpointSaver` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/base/__init__.py) | 检查点保存器抽象基类 |
| `MemorySaver` | [memory/__init__.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/memory/__init__.py) | 基于内存的检查点保存器 |
| `Checkpoint` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/base/__init__.py) | 检查点数据结构 TypedDict |
| `CheckpointMetadata` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/base/__init__.py) | 检查点元数据 TypedDict |
| `CheckpointTuple` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/base/__init__.py) | 检查点元组（config + checkpoint + metadata + parent_config） |

#### Checkpoint 数据结构

```python
class Checkpoint(TypedDict):
    v: int                              # 格式版本 (当前为 1)
    id: str                             # 检查点 ID（单调递增）
    ts: str                             # ISO 8601 时间戳
    channel_values: dict[str, Any]       # 通道值快照
    channel_versions: ChannelVersions    # 通道版本号
    versions_seen: dict[str, ChannelVersions]  # 节点已看到的通道版本
    updated_channels: list[str] | None   # 本检查点更新的通道
```

#### BaseCheckpointSaver 核心接口

```python
class BaseCheckpointSaver:
    def put(self, config, checkpoint, metadata, new_versions) -> RunnableConfig
    async def aput(self, config, checkpoint, metadata, new_versions) -> RunnableConfig

    def get_tuple(self, config) -> CheckpointTuple | None
    async def aget_tuple(self, config) -> CheckpointTuple | None

    def list(self, config, *, filter=None, before=None, limit=None) -> Iterator[CheckpointTuple]
    async def alist(self, config, *, filter=None, before=None, limit=None) -> AsyncIterator[CheckpointTuple]

    def delete_thread(self, thread_id) -> None
    async def adelete_thread(self, thread_id) -> None
```

### 5.2 Serde 序列化

**路径**: `langgraph/checkpoint/serde/`

| 类名 | 文件 | 说明 |
|------|------|------|
| `SerializerProtocol` | [base.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/serde/base.py) | 序列化器协议接口 |
| `JsonPlusSerializer` | [jsonplus.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/serde/jsonplus.py) | JSON 增强序列化器（支持 UUID、datetime 等） |
| `MsgPackSerializer` | [_msgpack.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/serde/_msgpack.py) | msgpack 高性能序列化器 |
| `EncryptedSerializer` | [encrypted.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/serde/encrypted.py) | 加密序列化器包装 |
| `EventHooksSerializer` | [event_hooks.py](file:///workspace/libs/checkpoint/langgraph/checkpoint/serde/event_hooks.py) | 带事件钩子的序列化器 |

### 5.3 Store 存储

**路径**: `langgraph/store/`

| 类名 | 文件 | 职责 |
|------|------|------|
| `BaseStore` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/store/base/__init__.py) | 键值存储抽象基类 |
| `InMemoryStore` | [memory/__init__.py](file:///workspace/libs/checkpoint/langgraph/store/memory/__init__.py) | 基于内存的存储实现 |
| `Item` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/store/base/__init__.py) | 存储项（value, key, namespace, created_at, updated_at） |
| `SearchItem` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/store/base/__init__.py) | 搜索结果项（含相似度分数） |

#### BaseStore 核心接口

```python
class BaseStore:
    def get(self, namespace, key) -> Item | None
    async def aget(self, namespace, key) -> Item | None

    def put(self, namespace, key, value, *, index=None) -> None
    async def aput(self, namespace, key, value, *, index=None) -> None

    def delete(self, namespace, key) -> None
    async def adelete(self, namespace, key) -> None

    def search(self, namespace, *, query=None, filter=None, limit=10, offset=0) -> list[SearchItem]
    async def asearch(self, namespace, *, query=None, filter=None, limit=10, offset=0) -> list[SearchItem]

    def list_namespaces(self, *, prefix=None, suffix=None, max_depth=None, limit=100, offset=0) -> list[tuple[str, ...]]
    async def alist_namespaces(self, *, prefix=None, suffix=None, max_depth=None, limit=100, offset=0) -> list[tuple[str, ...]]
```

#### 嵌入搜索支持

**路径**: `langgraph/store/base/embed.py`

提供向量搜索能力：
- `EmbeddingsFunc` / `AEmbeddingsFunc`: 嵌入函数类型
- `ensure_embeddings()`: 确保 embeddings 实例可用
- `tokenize_path()`: 路径分词
- `get_text_at_path()`: 从 Item 中提取指定路径的文本

#### 批量操作

**路径**: `langgraph/store/base/batch.py`

支持批量读取和写入，提高存储操作效率。

### 5.4 Cache 缓存

**路径**: `langgraph/cache/`

| 类名 | 文件 | 职责 |
|------|------|------|
| `BaseCache` | [base/__init__.py](file:///workspace/libs/checkpoint/langgraph/cache/base/__init__.py) | 缓存抽象基类 |
| `InMemoryCache` | [memory/__init__.py](file:///workspace/libs/checkpoint/langgraph/cache/memory/__init__.py) | 基于内存的缓存 |
| `RedisCache` | [redis/__init__.py](file:///workspace/libs/checkpoint/langgraph/cache/redis/__init__.py) | 基于 Redis 的缓存 |

#### BaseCache 核心接口

```python
class BaseCache(ABC, Generic[ValueT]):
    def get(self, keys: Sequence[FullKey]) -> dict[FullKey, ValueT]
    async def aget(self, keys: Sequence[FullKey]) -> dict[FullKey, ValueT]

    def set(self, pairs: Mapping[FullKey, tuple[ValueT, int | None]]) -> None
    async def aset(self, pairs: Mapping[FullKey, tuple[ValueT, int | None]]) -> None

    def clear(self, namespaces: Sequence[Namespace] | None = None) -> None
    async def aclear(self, namespaces: Sequence[Namespace] | None = None) -> None
```

- `FullKey = (Namespace, str)` — 命名空间 + 键名
- `Namespace = tuple[str, ...]` — 分层命名空间
- TTL 以秒为单位，`None` 表示永不过期

---

## 6. 持久化后端

### 6.1 PostgreSQL 后端

**包路径**: `libs/checkpoint-postgres/`
**PyPI**: `langgraph-checkpoint-postgres`
**核心依赖**: `langgraph-checkpoint`, `psycopg`

| 类名 | 文件 | 职责 |
|------|------|------|
| `PostgresSaver` | [checkpoint/postgres/__init__.py](file:///workspace/libs/checkpoint-postgres/langgraph/checkpoint/postgres/__init__.py) | 同步 Postgres 检查点保存器 |
| `AsyncPostgresSaver` | [checkpoint/postgres/aio.py](file:///workspace/libs/checkpoint-postgres/langgraph/checkpoint/postgres/aio.py) | 异步 Postgres 检查点保存器 |
| `PostgresStore` | [store/postgres/__init__.py](file:///workspace/libs/checkpoint-postgres/langgraph/store/postgres/__init__.py) | 同步 Postgres 键值存储 |
| `AsyncPostgresStore` | [store/postgres/aio.py](file:///workspace/libs/checkpoint-postgres/langgraph/store/postgres/aio.py) | 异步 Postgres 键值存储 |

### 6.2 SQLite 后端

**包路径**: `libs/checkpoint-sqlite/`
**PyPI**: `langgraph-checkpoint-sqlite`
**核心依赖**: `langgraph-checkpoint`

| 类名 | 文件 | 职责 |
|------|------|------|
| `SqliteSaver` | [checkpoint/sqlite/__init__.py](file:///workspace/libs/checkpoint-sqlite/langgraph/checkpoint/sqlite/__init__.py) | 同步 SQLite 检查点保存器 |
| `AsyncSqliteSaver` | [checkpoint/sqlite/aio.py](file:///workspace/libs/checkpoint-sqlite/langgraph/checkpoint/sqlite/aio.py) | 异步 SQLite 检查点保存器 |
| `SqliteStore` | [store/sqlite/__init__.py](file:///workspace/libs/checkpoint-sqlite/langgraph/store/sqlite/__init__.py) | 同步 SQLite 键值存储 |
| `AsyncSqliteStore` | [store/sqlite/aio.py](file:///workspace/libs/checkpoint-sqlite/langgraph/store/sqlite/aio.py) | 异步 SQLite 键值存储 |

---

## 7. SDK 模块: langgraph-sdk

**包路径**: `libs/sdk-py/langgraph_sdk/`
**PyPI**: `langgraph-sdk`
**核心依赖**: `httpx`, `orjson`

提供与 LangGraph API Server 交互的 Python 客户端。

### 关键类

| 类名 | 文件 | 职责 |
|------|------|------|
| `LangGraphClient` | [_async/client.py](file:///workspace/libs/sdk-py/langgraph_sdk/_async/client.py) | 异步客户端主类 |
| `SyncLanggraphClient` | [_sync/client.py](file:///workspace/libs/sdk-py/langgraph_sdk/_sync/client.py) | 同步客户端主类 |
| `AssistantsClient` | [_async/assistants.py](file:///workspace/libs/sdk-py/langgraph_sdk/_async/assistants.py) | 助手管理（CRUD） |
| `SyncAssistantsClient` | [_sync/assistants.py](file:///workspace/libs/sdk-py/langgraph_sdk/_sync/assistants.py) | 同步助手管理 |
| `ThreadsClient` | [_async/threads.py](file:///workspace/libs/sdk-py/langgraph_sdk/_async/threads.py) | 线程管理 |
| `SyncThreadsClient` | [_sync/threads.py](file:///workspace/libs/sdk-py/langgraph_sdk/_sync/threads.py) | 同步线程管理 |
| `RunsClient` | [_async/runs.py](file:///workspace/libs/sdk-py/langgraph_sdk/_async/runs.py) | 运行管理 |
| `SyncRunsClient` | [_sync/runs.py](file:///workspace/libs/sdk-py/langgraph_sdk/_sync/runs.py) | 同步运行管理 |
| `CronClient` | [_async/cron.py](file:///workspace/libs/sdk-py/langgraph_sdk/_async/cron.py) | 定时任务管理 |
| `SyncCronClient` | [_sync/cron.py](file:///workspace/libs/sdk-py/langgraph_sdk/_sync/cron.py) | 同步定时任务管理 |
| `StoreClient` | [_async/store.py](file:///workspace/libs/sdk-py/langgraph_sdk/_async/store.py) | 远程存储客户端 |
| `SyncStoreClient` | [_sync/store.py](file:///workspace/libs/sdk-py/langgraph_sdk/_sync/store.py) | 同步远程存储客户端 |
| `HttpClient` | [_async/http.py](file:///workspace/libs/sdk-py/langgraph_sdk/_async/http.py) | 异步 HTTP 客户端底层 |
| `SyncHttpClient` | [_sync/http.py](file:///workspace/libs/sdk-py/langgraph_sdk/_sync/http.py) | 同步 HTTP 客户端底层 |

### 辅助模块

| 模块 | 文件 | 职责 |
|------|------|------|
| `Auth` | [auth/__init__.py](file:///workspace/libs/sdk-py/langgraph_sdk/auth/__init__.py) | 认证模块 |
| `Encryption` | [encryption/__init__.py](file:///workspace/libs/sdk-py/langgraph_sdk/encryption/__init__.py) | 加密模块 |
| `SSE` | [sse.py](file:///workspace/libs/sdk-py/langgraph_sdk/sse.py) | Server-Sent Events 处理 |
| `Schema` | [schema.py](file:///workspace/libs/sdk-py/langgraph_sdk/schema.py) | 数据模型定义 |
| `Errors` | [errors.py](file:///workspace/libs/sdk-py/langgraph_sdk/errors.py) | SDK 错误类型 |
| `Cache` | [cache.py](file:///workspace/libs/sdk-py/langgraph_sdk/cache.py) | SDK 缓存机制 |
| `Runtime` | [runtime.py](file:///workspace/libs/sdk-py/langgraph_sdk/runtime.py) | SDK 运行时 |

### 工厂函数

```python
def get_client(url=None, *, api_key=None) -> LangGraphClient       # 创建异步客户端
def get_sync_client(url=None, *, api_key=None) -> SyncLanggraphClient  # 创建同步客户端
```

---

## 8. CLI 模块: langgraph-cli

**包路径**: `libs/cli/langgraph_cli/`
**PyPI**: `langgraph-cli`
**核心依赖**: `click`, `httpx`, `langgraph-sdk`, `pathspec`, `python-dotenv`

提供命令行工具，用于开发、构建和部署 LangGraph 应用。

### CLI 命令

| 命令 | 说明 |
|------|------|
| `langgraph dev` | 启动本地开发服务器 |
| `langgraph up` | 启动 LangGraph API 容器 |
| `langgraph build` | 构建 Docker 镜像 |
| `langgraph dockerfile` | 生成 Dockerfile |
| `langgraph new` | 从模板创建新项目 |
| `langgraph validate` | 验证 langgraph.json 配置 |
| `langgraph deploy` | 部署到 LangGraph 云服务 |

### 关键模块

| 文件 | 职责 |
|------|------|
| [cli.py](file:///workspace/libs/cli/langgraph_cli/cli.py) | CLI 入口，Click 命令定义 |
| [config.py](file:///workspace/libs/cli/langgraph_cli/config.py) | 配置文件解析与验证 |
| [docker.py](file:///workspace/libs/cli/langgraph_cli/docker.py) | Docker 镜像构建与容器管理 |
| [deploy.py](file:///workspace/libs/cli/langgraph_cli/deploy.py) | 部署逻辑 |
| [exec.py](file:///workspace/libs/cli/langgraph_cli/exec.py) | 命令执行（启动容器/服务器） |
| [host_backend.py](file:///workspace/libs/cli/langgraph_cli/host_backend.py) | 后端服务交互 |
| [schemas.py](file:///workspace/libs/cli/langgraph_cli/schemas.py) | 数据模型与验证规则 |
| [constants.py](file:///workspace/libs/cli/langgraph_cli/constants.py) | 常量定义 |
| [templates.py](file:///workspace/libs/cli/langgraph_cli/templates.py) | 项目模板生成 |
| [archive.py](file:///workspace/libs/cli/langgraph_cli/archive.py) | 项目存档 |
| [_ignore.py](file:///workspace/libs/cli/langgraph_cli/_ignore.py) | 忽略文件模式 |
| [uv_lock.py](file:///workspace/libs/cli/langgraph_cli/uv_lock.py) | uv 锁文件处理 |
| [analytics.py](file:///workspace/libs/cli/langgraph_cli/analytics.py) | 使用分析 |
| [progress.py](file:///workspace/libs/cli/langgraph_cli/progress.py) | 进度条显示 |
| [util.py](file:///workspace/libs/cli/langgraph_cli/util.py) | 通用工具函数 |

---

## 9. 模块间依赖关系

### 包依赖图

```
                    ┌──────────────┐
                    │  langgraph   │
                    │   (核心库)    │
                    └──────┬───────┘
                           │
            ┌──────────────┼──────────────┐
            │              │              │
            ▼              ▼              ▼
   ┌────────────┐  ┌──────────────┐  ┌──────────────┐
   │ checkpoint │  │   prebuilt   │  │    sdk-py    │
   │  (检查点)   │  │  (预构建)    │  │   (SDK)      │
   └─────┬──────┘  └──────┬───────┘  └──────┬───────┘
         │                │                  │
         │         ┌──────┘                  │
         │         │                         │
         ▼         ▼                         ▼
   ┌──────────┐  ┌──────────┐         ┌──────────┐
   │checkpoint│  │checkpoint│         │   cli    │
   │-postgres │  │ -sqlite  │         │ (CLI)    │
   └──────────┘  └──────────┘         └──────────┘
```

### 详细依赖矩阵

| 包 | 依赖 |
|----|------|
| `langgraph` | `langchain-core>=1.4.0a2`, `langgraph-checkpoint>=4.1.0a4`, `langgraph-sdk>=0.3.0`, `langgraph-prebuilt>=1.1.0a2`, `xxhash>=3.5.0`, `pydantic>=2.7.4` |
| `langgraph-prebuilt` | `langgraph-checkpoint>=2.1.0`, `langchain-core>=1.3.1` |
| `langgraph-checkpoint` | `langchain-core>=0.2.38`, `ormsgpack>=1.12.0` |
| `langgraph-sdk` | `httpx>=0.25.2`, `orjson>=3.11.5` |
| `langgraph-cli` | `click>=8.1.7`, `httpx>=0.24.0`, `langgraph-sdk>=0.1.0`, `pathspec>=0.11.0`, `python-dotenv>=0.8.0` |
| `langgraph-checkpoint-postgres` | `langgraph-checkpoint`, `psycopg` |
| `langgraph-checkpoint-sqlite` | `langgraph-checkpoint` |

### 内部模块依赖关系 (langgraph 核心库)

```
graph.state ──────► pregel.main (Pregel)
    │                   │
    │                   ├──► pregel._algo (算法)
    │                   ├──► pregel._call (调用)
    │                   ├──► pregel._read (PregelNode, ChannelRead)
    │                   ├──► pregel._write (ChannelWrite)
    │                   ├──► pregel._loop (执行循环)
    │                   ├──► pregel._runner (运行器)
    │                   └──► pregel._tools (工具集成)
    │
    ├──► channels.* (通道系统)
    ├──► managed.* (托管值)
    └──► graph._branch / graph._node (分支/节点)

func ──────► pregel.main (Pregel)
    ├──► pregel._call
    ├──► pregel._read
    └──► pregel._write

runtime ──────► config
    └──► _internal._constants

stream ──────► pregel.*
    └──► channels.*

config ──────► _internal._constants
    └──► langchain-core (RunnableConfig)

types ──────► _internal.*
    └──► checkpoint.base

errors ──────► types (Interrupt, Command)
```

---

## 10. 模块使用方式

### 10.1 StateGraph 基本用法

```python
from typing import Annotated
from typing_extensions import TypedDict
import operator
from langgraph.graph import StateGraph, START, END

class State(TypedDict):
    messages: Annotated[list, operator.add]
    count: int

def node_a(state: State):
    return {"messages": ["hello"], "count": state["count"] + 1}

def node_b(state: State):
    return {"messages": ["world"]}

builder = StateGraph(State)
builder.add_node("a", node_a)
builder.add_node("b", node_b)
builder.add_edge(START, "a")
builder.add_edge("a", "b")
builder.add_edge("b", END)

graph = builder.compile()
result = graph.invoke({"messages": [], "count": 0})
```

### 10.2 Functional API 用法

```python
from langgraph.func import entrypoint, task
from langgraph.checkpoint.memory import InMemorySaver

@task
def process(x: int) -> int:
    return x * 2

@entrypoint(checkpointer=InMemorySaver())
def workflow(numbers: list[int]) -> list[int]:
    futures = [process(n) for n in numbers]
    return [f.result() for f in futures]

config = {"configurable": {"thread_id": "1"}}
result = workflow.invoke([1, 2, 3], config)
```

### 10.3 人机协作 (Human-in-the-Loop)

```python
from langgraph.types import interrupt, Command
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import StateGraph, START, END

class State(TypedDict):
    value: str
    human_input: str | None

def node(state: State):
    answer = interrupt("请提供输入")
    return {"human_input": answer}

builder = StateGraph(State)
builder.add_node("node", node)
builder.add_edge(START, "node")
builder.add_edge("node", END)

checkpointer = InMemorySaver()
graph = builder.compile(checkpointer=checkpointer)

config = {"configurable": {"thread_id": "1"}}

# 第一次调用 — 触发中断
for chunk in graph.stream({"value": "test", "human_input": None}, config):
    print(chunk)

# 恢复执行
for chunk in graph.stream(Command(resume="用户输入"), config):
    print(chunk)
```

### 10.4 使用 ToolNode

```python
from langchain_core.tools import tool
from langgraph.prebuilt import ToolNode, tools_condition
from langgraph.graph import StateGraph, START, END
from langgraph.graph.message import MessagesState

@tool
def search(query: str) -> str:
    return f"搜索结果: {query}"

tool_node = ToolNode([search])

builder = StateGraph(MessagesState)
builder.add_node("tools", tool_node)
builder.add_conditional_edges("agent", tools_condition)
builder.add_edge("tools", "agent")
```

### 10.5 使用 ReAct Agent

```python
from langgraph.prebuilt import create_react_agent
from langchain_core.tools import tool

@tool
def add(a: int, b: int) -> int:
    return a + b

agent = create_react_agent(model, [add])
result = agent.invoke({"messages": [("user", "3+5等于几?")]})
```

### 10.6 使用检查点持久化

```python
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.sqlite import SqliteSaver
# 或异步版本
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

# 内存
checkpointer = InMemorySaver()

# SQLite
with SqliteSaver.from_conn_string("checkpoints.db") as checkpointer:
    graph = builder.compile(checkpointer=checkpointer)
    result = graph.invoke(input, config)

# 获取状态快照
snapshot = graph.get_state(config)
print(snapshot.values)
print(snapshot.next)

# 时间旅行
history = list(graph.get_state_history(config))
```

### 10.7 使用 Store 持久存储

```python
from langgraph.store.memory import InMemoryStore

store = InMemoryStore()
store.put(("users",), "user_123", {"name": "Alice", "age": 30})

item = store.get(("users",), "user_123")
print(item.value)  # {"name": "Alice", "age": 30}

# 向量搜索
results = store.search(("users",), query="Alice", limit=5)
```

### 10.8 使用 SDK 客户端

```python
from langgraph_sdk import get_client, get_sync_client

# 异步
async with get_client(url="http://localhost:2024") as client:
    assistant = await client.assistants.create(graph_id="my_graph")
    thread = await client.threads.create()
    run = await client.runs.create(thread_id=thread["thread_id"],
                                    assistant_id=assistant["assistant_id"])

# 同步
client = get_sync_client(url="http://localhost:2024")
assistant = client.assistants.create(graph_id="my_graph")
```

### 10.9 使用 CLI

```bash
# 开发模式
langgraph dev

# 构建镜像
langgraph build

# 验证配置
langgraph validate

# 创建新项目
langgraph new my_project

# 部署
langgraph deploy
```

---

> **文档生成时间**: 2026-05-08
> **基于代码版本**: langgraph 1.2.0a7
