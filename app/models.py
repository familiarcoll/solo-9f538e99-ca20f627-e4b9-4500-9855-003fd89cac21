"""Request / response schemas for the scheduling API."""

from __future__ import annotations

from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from .config import settings

JobState = Literal["queued", "starting", "running", "succeeded", "cancelled", "failed"]
TERMINAL_STATES = ("succeeded", "cancelled", "failed")


class JobCreate(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    duration_seconds: float = Field(
        ...,
        gt=0,
        le=settings.max_duration_seconds,
        examples=[2.0],
        validation_alias=AliasChoices(
            "duration_seconds", "duration", "seconds", "run_seconds"
        ),
        description=(
            "内置 CPU 基准的运行秒数（按墙钟时间计，每个被绑逻辑 CPU 各跑这么久）。"
            f"允许范围 {settings.min_duration_seconds}..{settings.max_duration_seconds} 秒。"
            "兼容别名：duration / seconds / run_seconds。"
        ),
    )
    physical_cores: int = Field(
        ...,
        ge=settings.min_physical_cores,
        le=settings.max_physical_cores,
        examples=[2],
        validation_alias=AliasChoices(
            "physical_cores", "cores", "core_count", "num_cores"
        ),
        description=(
            "需要独占的物理核数；调度器只会在同一个 NUMA 节点上分配完整物理核"
            "（该核的全部在线逻辑 CPU 都必须在服务进程亲和掩码内）。"
            "兼容别名：cores / core_count / num_cores。"
        ),
    )
    name: str | None = Field(
        default=None,
        max_length=128,
        examples=["smoke-test"],
        validation_alias=AliasChoices("name", "label"),
        description="可选的作业备注名（兼容别名 label）。",
    )


class AllocatedCore(BaseModel):
    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: list[int]


class JobEvent(BaseModel):
    ts: float
    event: str
    detail: dict = Field(default_factory=dict)


class PerCpuSample(BaseModel):
    cpu: int = Field(description="逻辑 CPU 编号")
    operations: int = Field(description="该 CPU 在采样窗口内开始并完成的运算数")
    first_op_delay_ms: float | None = Field(
        default=None,
        description="该 CPU 首次运算相对窗口起点的偏差（毫秒）；窗口内无运算时为 null",
    )
    bound_cpus: list[int] = Field(
        default_factory=list,
        description="worker 就绪时自检回读的亲和掩码（应恰为 [cpu]）",
    )


class BenchmarkDetail(BaseModel):
    benchmark: str = Field(description="内置基准负载标识")
    prep_seconds: float | None = Field(
        default=None,
        description="准备耗时（秒）：fork 全部 worker、各自绑核校验并全员就绪所用时间",
    )
    prep_timeout_seconds: float = Field(description="配置的准备时限（秒，自领核时刻起算）")
    window_seconds: float | None = Field(
        default=None, description="全组共享采样窗口长度（秒，单调时钟，等于请求的运行秒数）"
    )
    window_start_monotonic: float | None = Field(
        default=None, description="采样窗口起点（CLOCK_MONOTONIC 秒）"
    )
    window_end_monotonic: float | None = Field(
        default=None, description="采样窗口终点（CLOCK_MONOTONIC 秒）"
    )
    window_start_at: str | None = Field(default=None, description="采样窗口起点（UTC 墙钟）")
    window_end_at: str | None = Field(default=None, description="采样窗口终点（UTC 墙钟）")
    per_cpu: list[PerCpuSample] = Field(
        default_factory=list,
        description="各逻辑 CPU 的首次运算偏差与窗口内运算数",
    )


class JobOut(BaseModel):
    id: str = Field(description="作业 ID，用于查询 / 取消")
    name: str | None = None
    duration_seconds: float
    physical_cores: int
    state: JobState
    cancel_requested: bool = False
    numa_node: int | None = Field(default=None, description="实际分配所在的 NUMA 节点")
    allocated_cores: list[AllocatedCore] = Field(default_factory=list)
    bound_cpus: list[int] = Field(
        default_factory=list,
        description="基准子进程实际绑定的逻辑 CPU 列表（所分配整核的全部兄弟线程）",
    )
    pid: int | None = Field(default=None, description="基准子进程 PID")
    ops_per_second: float | None = Field(
        default=None, description="聚合每秒完成运算次数（全组窗口内运算总数 / 窗口长度）"
    )
    total_operations: int | None = Field(
        default=None, description="全组在采样窗口内开始并完成的运算总数"
    )
    elapsed_seconds: float | None = Field(
        default=None, description="采样窗口长度（秒，单调时钟）"
    )
    benchmark: BenchmarkDetail | None = Field(
        default=None,
        description="窗口化采样详情：准备耗时、采样起止、各 CPU 首次运算偏差与运算数",
    )
    failure_reason: str | None = Field(default=None, description="失败 / 拒绝派工原因")
    created_at: str
    started_at: str | None = None
    finished_at: str | None = None
    events: list[JobEvent] = Field(default_factory=list)


class CancelResponse(BaseModel):
    cancel_accepted: bool
    message: str
    job: JobOut


class TopologyCore(BaseModel):
    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: list[int]


class TopologyNode(BaseModel):
    numa_node: int
    physical_cores: int
    eligible_whole_cores: int
    free_whole_cores: int
    cores: list[TopologyCore]


class IneligibleCore(BaseModel):
    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: list[int]
    reason: str


class TopologyOut(BaseModel):
    online_cpus: list[int]
    service_affinity_cpus: list[int]
    eligible_whole_core_total: int
    nodes: list[TopologyNode]
    ineligible_cores: list[IneligibleCore]


class HealthOut(BaseModel):
    status: str
    service: str
    version: str
    time: str
    active_jobs: int
    queued_jobs: int
    eligible_whole_cores: int
