"""Pydantic schemas for the Distributed Registry Simulator API."""

from typing import Dict, List, Literal, Optional
from pydantic import BaseModel, Field, field_validator


NodeIdLiteral = Literal["node-a", "node-b", "node-c"]
NodeStatusLiteral = Literal["online", "offline"]
NodeRoleLiteral = Literal["leader", "follower", "candidate"]
OperationLiteral = Literal["CREATE", "UPDATE", "DELETE"]


class LocalRegistryItem(BaseModel):
    key: str
    value: str
    version: int
    commit_index: int
    term: int
    updated_at: str
    updated_by_node: str
    is_demo: bool = False


class NetworkLink(BaseModel):
    source: str
    target: str
    connected: bool
    active_traffic: bool = False


class NodeState(BaseModel):
    node_id: str
    label: str
    status: NodeStatusLiteral
    role: NodeRoleLiteral
    term: int
    voted_for: Optional[str] = None
    last_heartbeat: Optional[str] = None
    replication_index: int
    commit_index: int
    last_applied: int = 0
    snapshot_index: int = 0
    snapshot_term: int = 0
    has_quorum: bool
    is_stale_leader: bool = False
    reachable_nodes: List[str]
    connectivity: Dict[str, bool]
    local_registry: Dict[str, LocalRegistryItem]
    uncommitted_count: int = 0
    lag: int = 0
    election_count: int = 0
    total_rpcs: int = 0
    failed_rpcs: int = 0
    avg_rpc_latency_ms: float = 0.0
    network_delay_ms: int = 0
    packet_loss_pct: float = 0.0
    next_index: Dict[str, int] = Field(default_factory=dict)
    match_index: Dict[str, int] = Field(default_factory=dict)


class ClusterOverview(BaseModel):
    cluster_health: Literal["healthy", "recovering", "degraded", "critical", "no_quorum"]
    replication_health: Literal["synced", "lagging", "degraded", "unavailable"]
    total_nodes: int
    healthy_nodes: int
    failed_nodes: int
    quorum_size: int
    has_quorum: bool
    current_leader: Optional[str] = None
    current_leader_label: Optional[str] = None
    current_term: int
    committed_index: int
    latest_log_index: int
    total_keys: int
    partition_active: bool
    links: List[NetworkLink]
    nodes: List[NodeState]


class RegistryEntryResponse(BaseModel):
    key: str
    value: str
    version: int
    commit_index: int
    term: int
    updated_at: str
    updated_by_node: str
    replicated_nodes: List[str]
    replication_status: Literal["fully_replicated", "quorum_committed", "lagging"]
    is_demo: bool = False


class RegistryListResponse(BaseModel):
    entries: List[RegistryEntryResponse]
    total: int
    committed_index: int


class RegistryWriteRequest(BaseModel):
    key: str = Field(..., min_length=1, max_length=128)
    value: str = Field(..., min_length=0, max_length=4096)
    target_node_id: Optional[NodeIdLiteral] = Field(
        default=None,
        description="Optional node ID to route the write to (for testing stale leader / follower / minority rejection).",
    )
    expected_term: Optional[int] = Field(
        default=None,
        ge=0,
        description="Optional term expected by the client (for testing stale leader term rejection).",
    )
    idempotency_key: Optional[str] = Field(default=None, max_length=128)

    @field_validator("key")
    @classmethod
    def validate_key(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("Key cannot be empty or whitespace")
        if any(c.isspace() for c in cleaned):
            raise ValueError("Key cannot contain whitespace characters")
        return cleaned


class RegistryUpdateRequest(BaseModel):
    value: str = Field(..., min_length=0, max_length=4096)
    expected_version: Optional[int] = Field(default=None, ge=1)
    target_node_id: Optional[NodeIdLiteral] = None
    expected_term: Optional[int] = Field(default=None, ge=0)
    idempotency_key: Optional[str] = Field(default=None, max_length=128)


class RegistryDeleteRequest(BaseModel):
    target_node_id: Optional[NodeIdLiteral] = None
    expected_term: Optional[int] = Field(default=None, ge=0)
    idempotency_key: Optional[str] = Field(default=None, max_length=128)


class WriteOperationResult(BaseModel):
    success: bool
    operation: OperationLiteral
    key: str
    value: Optional[str] = None
    version: Optional[int] = None
    commit_index: Optional[int] = None
    log_index: Optional[int] = None
    term: int
    leader_id: str
    acks: List[str]
    quorum_required: int
    idempotent_replay: bool = False
    message: str
    entry: Optional[RegistryEntryResponse] = None


class NetworkFaultRequest(BaseModel):
    node_id: Optional[NodeIdLiteral] = None
    delay_ms: Optional[int] = Field(default=None, ge=0, le=5000)
    packet_loss_pct: Optional[float] = Field(default=None, ge=0.0, le=100.0)
    clear_all: bool = False


class AiChatTurn(BaseModel):
    role: Literal["user", "assistant"]
    content: str = Field(..., min_length=1, max_length=4000)


class AiChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=4000)
    history: List[AiChatTurn] = Field(default_factory=list, max_length=20)


class LogEntryResponse(BaseModel):
    index: int
    term: int
    operation: OperationLiteral
    key: str
    value: Optional[str] = None
    version: int
    status: Literal["committed", "uncommitted", "rolled_back"]
    acks: List[str]
    leader_id: str
    timestamp: str


class NodeReplicationStatus(BaseModel):
    node_id: str
    label: str
    status: NodeStatusLiteral
    role: NodeRoleLiteral
    term: int
    replication_index: int
    commit_index: int
    lag: int
    uncommitted_entries: int
    synced: bool


class ReplicationStatusResponse(BaseModel):
    committed_index: int
    latest_log_index: int
    quorum_size: int
    has_quorum: bool
    current_leader: Optional[str] = None
    current_term: int
    nodes: List[NodeReplicationStatus]
    log_entries: List[LogEntryResponse]
    uncommitted_entries: List[LogEntryResponse]


class ElectionRequest(BaseModel):
    candidate_node_id: Optional[NodeIdLiteral] = None


class ElectionResult(BaseModel):
    success: bool
    elected_leader: Optional[str] = None
    elected_leader_label: Optional[str] = None
    term: int
    voters: List[str]
    message: str


class NodeActionResult(BaseModel):
    success: bool
    node_id: str
    status: NodeStatusLiteral
    role: NodeRoleLiteral
    term: int
    current_leader: Optional[str] = None
    synced_entries: int = 0
    message: str


class PartitionRequest(BaseModel):
    isolate_node_id: Optional[NodeIdLiteral] = None
    blocked_links: Optional[List[List[NodeIdLiteral]]] = Field(
        default=None,
        description="Optional list of 2-node pairs to disconnect, e.g. [['node-a', 'node-b']].",
    )


class PartitionResult(BaseModel):
    success: bool
    partition_active: bool
    links: List[NetworkLink]
    current_leader: Optional[str] = None
    current_term: int
    has_quorum: bool
    message: str


class ClusterEventResponse(BaseModel):
    id: int
    timestamp: str
    category: str
    node_id: Optional[str] = None
    description: str
    operation: Optional[str] = None
    index: Optional[int] = None
    term: Optional[int] = None
    success: bool = True


class EventListResponse(BaseModel):
    events: List[ClusterEventResponse]
    total: int
