import os
from dataclasses import dataclass, field
from decimal import Decimal
from math import ceil, floor
from pathlib import Path
from urllib.parse import urlsplit

from app.contracts import DEFAULT_FILE_QUOTA_BYTES, DEFAULT_MODEL_MAX_TOKENS
from app.workspace.io import MAX_UPLOAD
from app.workspace.objects import S3Config


@dataclass(frozen=True)
class Settings:
    database_url: str = field(default="", repr=False)
    database_schema: str = "public"
    model_base_url: str = ""
    model_name: str = ""
    model_api_key: str = field(default="", repr=False)
    model_stream_usage: bool = True
    model_timeout: float = 120.0
    summary_timeout: float = 120.0
    summary_max_tokens: int = 8192
    compaction_trigger_ratio: float = 0.8
    compaction_target_ratio: float = 0.25
    model_max_tokens: int = DEFAULT_MODEL_MAX_TOKENS
    tavily_api_key: str = field(default="", repr=False)
    auth_origins: tuple[str, ...] = ("http://127.0.0.1:8000", "http://localhost:8000")
    auth_cookie_secure: bool = False
    auth_session_seconds: int = 7 * 24 * 3600
    auth_hash_slots: int = 2
    auth_hash_waiters: int = 4
    auth_attempt_capacity: int = 10_000
    auth_register_limit: int = 10
    auth_register_slots: int = 1
    auth_failure_window: int = 300
    auth_account_failures: int = 10
    auth_address_failures: int = 50
    upstream_timeout: float = 10.0
    heartbeat_interval: float = 10.0
    repair_interval: float = 1.0
    enable_scheduler: bool = True
    schedule_scan_interval: float = 2.0
    shutdown_timeout: float = 10.0
    lease_seconds: float = 30.0
    lease_heartbeat_interval: float = 10.0
    worker_concurrency: int = 2
    worker_poll_interval: float = 0.25
    worker_db_timeout: float = 3.0
    run_execution_seconds: float = 900.0
    lease_renew_attempts: int = 3
    max_iterations: int | None = None
    max_tool_calls: int | None = None
    loop_mode: str = "enforce"
    step_attempts: int = 3
    retry_base: float = 1.0
    retry_cap: float = 8.0
    retry_wait: float = 10.0
    service_context_tokens: int = 200_000
    model_context_tokens: int = 200_000
    model_input_tokens: int = 200_000
    context_margin_tokens: int = 512
    context_policy: str = "rolling"
    max_output_chars: int = 8000
    delta_chars: int = 80
    file_root: Path = Path(__file__).resolve().parents[2] / "data" / "files"
    file_quota_bytes: int = DEFAULT_FILE_QUOTA_BYTES
    s3: S3Config | None = field(default=None, repr=False)
    s3_incomplete: bool = False
    s3_probe_timeout: float = 1.0
    upload_slots: int = 4
    download_slots: int = 4
    download_delivery_slots: int = 16
    download_delivery_wait: float = 1.0
    download_delivery_timeout: float = 120.0
    pdf_slots: int = 2
    pdf_cache_bytes: int = 32 * 1024 * 1024
    pdf_cache_retention: float = 3600
    receive_timeout: float = 60
    upload_timeout: float = 160
    download_timeout: float = 45
    pdf_timeout: float = 6.0
    pdf_memory_mb: int = 256
    memory_enabled: bool = True
    redis_url: str = field(default="", repr=False)
    redis_prefix: str = "p0"
    redis_timeout: float = 0.25
    redis_recheck_interval: float = 5.0
    redis_pool_size: int = 16
    redis_ttl: int = 1800
    redis_terminal_ttl: int = 30
    redis_max_batches: int = 1024
    redis_max_bytes: int = 256 * 1024
    degraded_poll_interval: float = 2.0
    stream_auth_interval: float = 10.0
    stream_auth_max_age: float = 15.0
    memory_user_bytes: int = 1024
    memory_project_bytes: int = 1536

    def __post_init__(self) -> None:
        positive_fields = (
            "model_timeout",
            "model_max_tokens",
            "summary_max_tokens",
            "summary_timeout",
            "upstream_timeout",
            "heartbeat_interval",
            "repair_interval",
            "schedule_scan_interval",
            "shutdown_timeout",
            "lease_seconds",
            "lease_heartbeat_interval",
            "worker_poll_interval",
            "worker_db_timeout",
            "run_execution_seconds",
            "lease_renew_attempts",
            "step_attempts",
            "retry_base",
            "retry_cap",
            "service_context_tokens",
            "model_context_tokens",
            "model_input_tokens",
            "context_margin_tokens",
            "max_output_chars",
            "delta_chars",
            "file_quota_bytes",
            "s3_probe_timeout",
            "pdf_cache_retention",
            "pdf_timeout",
            "receive_timeout",
            "upload_timeout",
            "download_timeout",
            "download_delivery_wait",
            "download_delivery_timeout",
            "pdf_memory_mb",
            "memory_user_bytes",
            "memory_project_bytes",
            "auth_session_seconds",
            "auth_hash_slots",
            "auth_failure_window",
            "auth_account_failures",
            "auth_address_failures",
        )
        for name in positive_fields:
            if not 0 < getattr(self, name) < float("inf"):
                raise ValueError(f"{name} must be positive")
        for name in (
            "worker_concurrency",
            "upload_slots",
            "download_slots",
            "download_delivery_slots",
            "pdf_slots",
            "auth_register_slots",
            "auth_register_limit",
            "auth_attempt_capacity",
        ):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if type(self.pdf_cache_bytes) is not int or self.pdf_cache_bytes < MAX_UPLOAD:
            raise ValueError("pdf_cache_bytes must fit a maximum size upload")
        if self.auth_attempt_capacity < 2:
            raise ValueError("auth_attempt_capacity must fit both address and username")
        if not 0 < self.compaction_target_ratio < self.compaction_trigger_ratio < 1:
            raise ValueError(
                "Expected 0 < P2_COMPACTION_TARGET_RATIO < P2_COMPACTION_TRIGGER_RATIO < 1"
            )
        if self.input_budget <= 0:
            raise ValueError("Model window must leave room for input, output and safety margin")
        if self.lease_heartbeat_interval >= self.lease_seconds:
            raise ValueError("Lease heartbeat interval must be shorter than the lease")
        if type(self.step_attempts) is not int:
            raise ValueError("step_attempts must be a positive integer")
        for name in ("max_iterations", "max_tool_calls"):
            limit = getattr(self, name)
            if limit is not None and (type(limit) is not int or limit <= 0):
                raise ValueError(f"{name} must be a positive integer when configured")
        if not 0 <= self.retry_wait < float("inf") or self.retry_base > self.retry_cap:
            raise ValueError("Invalid Step retry wait budget or backoff range")
        if self.context_policy not in {"rolling", "p1", "full"}:
            raise ValueError("P2_CONTEXT_POLICY must be rolling, p1 or full")
        if self.loop_mode not in {"observe", "enforce"}:
            raise ValueError("P03_LOOP_MODE must be observe or enforce")
        if not 0 < self.degraded_poll_interval <= self.stream_auth_interval:
            raise ValueError("Degraded status checks must fit the stream authentication interval")
        if not self.stream_auth_interval < self.stream_auth_max_age <= 30:
            raise ValueError("Stream authentication requires a bounded validity window")
        if self.redis_url:
            redis = urlsplit(self.redis_url)
            if (
                redis.scheme not in {"redis", "rediss"}
                or not redis.hostname
                or redis.query
                or redis.fragment
                or (redis.port is not None and redis.port == 0)
                or (redis.path and not redis.path[1:].isdigit() and redis.path != "/")
            ):
                raise ValueError("P04_REDIS_URL must be a valid Redis URL or empty")
            if not self.redis_prefix or not all(
                char.isascii() and (char.isalnum() or char in "_-") for char in self.redis_prefix
            ):
                raise ValueError("P04_REDIS_PREFIX must be an ASCII key segment")
            if not 0 < self.redis_timeout <= 2 or not 0 < self.redis_recheck_interval <= 5:
                raise ValueError("Redis timeout and PG reconciliation interval must be bounded")
            if not 2 <= self.redis_pool_size <= 128:
                raise ValueError("Redis pool must allow subscription and command connections")
            if (
                self.redis_ttl <= self.run_execution_seconds
                or not 0 < self.redis_terminal_ttl <= self.redis_ttl
            ):
                raise ValueError("Redis TTL must cover the Run deadline and terminal retention")
            if not 0 < self.redis_max_batches <= 4096 or not 0 < self.redis_max_bytes <= 256 * 1024:
                raise ValueError("Redis prefix limits must fit the SSE reader")
        if self.auth_hash_waiters < 0 or not self.auth_origins:
            raise ValueError("Configure at least one origin and a nonnegative hash queue")
        for origin in self.auth_origins:
            url = urlsplit(origin)
            if (
                not url.hostname
                or url.username
                or url.password
                or url.path
                or url.query
                or url.fragment
                or origin != f"{url.scheme}://{url.netloc}"
                or (self.auth_cookie_secure and url.scheme != "https")
                or (
                    not self.auth_cookie_secure
                    and (
                        url.scheme != "http"
                        or url.hostname not in {"localhost", "127.0.0.1", "::1"}
                    )
                )
            ):
                raise ValueError("Use exact HTTPS origins or explicit loopback HTTP development")

    @classmethod
    def from_env(cls) -> "Settings":
        from dotenv import load_dotenv

        load_dotenv(Path(__file__).resolve().parents[2] / ".env", override=False)
        # Keep environment overrides explicit. The dataclass owns the tuning defaults.
        raw_origins = os.getenv("P41_PUBLIC_ORIGINS", ",".join(cls.auth_origins))
        origins = tuple(origin.strip() for origin in raw_origins.split(",") if origin.strip())
        secure = os.getenv("P41_COOKIE_SECURE", str(int(cls.auth_cookie_secure)))
        if secure not in {"0", "1"}:
            raise ValueError("P41_COOKIE_SECURE must be 0 or 1")
        usage = os.getenv("OPENAI_STREAM_USAGE", str(int(cls.model_stream_usage)))
        if usage not in {"0", "1"}:
            raise ValueError("OPENAI_STREAM_USAGE must be 0 or 1")
        memory = os.getenv("P45_MEMORY_ENABLED", str(int(cls.memory_enabled)))
        if memory not in {"0", "1"}:
            raise ValueError("P45_MEMORY_ENABLED must be 0 or 1")
        scheduler = os.getenv("P1_ENABLE_SCHEDULER", str(int(cls.enable_scheduler)))
        if scheduler not in {"0", "1"}:
            raise ValueError("P1_ENABLE_SCHEDULER must be 0 or 1")
        required = [
            os.getenv("P1_S3_" + name, "")
            for name in ("ENDPOINT", "BUCKET", "PREFIX", "ACCESS_KEY", "SECRET_KEY")
        ]
        s3 = (
            S3Config(
                *required,
                region=os.getenv("P1_S3_REGION", "us-east-1"),
                connections=int(os.getenv("P1_S3_CONNECTIONS", "8")),
                retries=int(os.getenv("P1_S3_RETRIES", "1")),
                connect_timeout=float(os.getenv("P1_S3_CONNECT_TIMEOUT", "3")),
                read_timeout=float(os.getenv("P1_S3_READ_TIMEOUT", "15")),
            )
            if all(required)
            else None
        )
        return cls(
            s3=s3,
            s3_incomplete=any(required) and not all(required),
            s3_probe_timeout=float(os.getenv("P1_S3_PROBE_TIMEOUT", cls.s3_probe_timeout)),
            upload_slots=int(os.getenv("P1_UPLOAD_SLOTS", cls.upload_slots)),
            download_slots=int(os.getenv("P1_DOWNLOAD_SLOTS", cls.download_slots)),
            download_delivery_slots=int(
                os.getenv("P1_DOWNLOAD_DELIVERY_SLOTS", cls.download_delivery_slots)
            ),
            download_delivery_wait=float(
                os.getenv("P1_DOWNLOAD_DELIVERY_WAIT", cls.download_delivery_wait)
            ),
            download_delivery_timeout=float(
                os.getenv("P1_DOWNLOAD_DELIVERY_TIMEOUT", cls.download_delivery_timeout)
            ),
            pdf_cache_bytes=int(os.getenv("P1_PDF_CACHE_BYTES", cls.pdf_cache_bytes)),
            pdf_cache_retention=float(os.getenv("P1_PDF_CACHE_RETENTION", cls.pdf_cache_retention)),
            pdf_slots=int(os.getenv("P1_PDF_SLOTS", cls.pdf_slots)),
            receive_timeout=float(os.getenv("P1_RECEIVE_TIMEOUT", cls.receive_timeout)),
            upload_timeout=float(os.getenv("P1_UPLOAD_TIMEOUT", cls.upload_timeout)),
            download_timeout=float(os.getenv("P1_DOWNLOAD_TIMEOUT", cls.download_timeout)),
            database_url=os.getenv("DATABASE_URL", ""),
            database_schema=os.getenv("P0_DATABASE_SCHEMA", cls.database_schema),
            model_base_url=os.getenv("OPENAI_BASE_URL") or os.getenv("LLM_BASE_URL", ""),
            model_name=os.getenv("OPENAI_MODEL") or os.getenv("LLM_MODEL", ""),
            model_api_key=os.getenv("OPENAI_API_KEY") or os.getenv("LLM_API_KEY", ""),
            model_stream_usage=usage == "1",
            model_timeout=float(
                os.getenv("P0_MODEL_TIMEOUT") or os.getenv("LLM_TIMEOUT", str(cls.model_timeout))
            ),
            compaction_trigger_ratio=float(
                os.getenv("P2_COMPACTION_TRIGGER_RATIO", str(cls.compaction_trigger_ratio))
            ),
            compaction_target_ratio=float(
                os.getenv("P2_COMPACTION_TARGET_RATIO", str(cls.compaction_target_ratio))
            ),
            summary_timeout=float(os.getenv("P2_SUMMARY_TIMEOUT", str(cls.summary_timeout))),
            summary_max_tokens=int(os.getenv("P2_SUMMARY_MAX_TOKENS", str(cls.summary_max_tokens))),
            model_max_tokens=int(os.getenv("P0_MODEL_MAX_TOKENS", str(cls.model_max_tokens))),
            tavily_api_key=os.getenv("TAVILY_API_KEY", "").strip(),
            max_output_chars=int(os.getenv("P0_MAX_OUTPUT_CHARS", str(cls.max_output_chars))),
            delta_chars=int(os.getenv("P04_DELTA_CHARS", str(cls.delta_chars))),
            upstream_timeout=float(os.getenv("P0_UPSTREAM_TIMEOUT", str(cls.upstream_timeout))),
            auth_origins=origins,
            auth_cookie_secure=secure == "1",
            auth_attempt_capacity=int(
                os.getenv("P41_ATTEMPT_CAPACITY", str(cls.auth_attempt_capacity))
            ),
            auth_register_limit=int(os.getenv("P41_REGISTER_LIMIT", str(cls.auth_register_limit))),
            auth_register_slots=int(os.getenv("P41_REGISTER_SLOTS", str(cls.auth_register_slots))),
            auth_hash_slots=int(os.getenv("P41_HASH_SLOTS", str(cls.auth_hash_slots))),
            auth_hash_waiters=int(os.getenv("P41_HASH_WAITERS", str(cls.auth_hash_waiters))),
            auth_failure_window=int(
                os.getenv("P41_LOGIN_FAILURE_WINDOW", str(cls.auth_failure_window))
            ),
            auth_account_failures=int(
                os.getenv("P41_LOGIN_ACCOUNT_FAILURES", str(cls.auth_account_failures))
            ),
            auth_address_failures=int(
                os.getenv("P41_LOGIN_ADDRESS_FAILURES", str(cls.auth_address_failures))
            ),
            file_root=Path(os.getenv("P1_FILE_ROOT", str(cls.file_root))),
            file_quota_bytes=int(os.getenv("P1_FILE_QUOTA_BYTES", str(cls.file_quota_bytes))),
            pdf_timeout=float(os.getenv("P1_PDF_TIMEOUT", str(cls.pdf_timeout))),
            pdf_memory_mb=int(os.getenv("P1_PDF_MEMORY_MB", str(cls.pdf_memory_mb))),
            memory_enabled=memory == "1",
            enable_scheduler=scheduler == "1",
            redis_url=os.getenv("P04_REDIS_URL", "redis://127.0.0.1:6379/0"),
            redis_prefix=os.getenv("P04_REDIS_PREFIX", cls.redis_prefix),
            redis_timeout=float(os.getenv("P04_REDIS_TIMEOUT", str(cls.redis_timeout))),
            redis_recheck_interval=float(
                os.getenv("P04_REDIS_RECHECK_SECONDS", str(cls.redis_recheck_interval))
            ),
            degraded_poll_interval=float(
                os.getenv("P04_DEGRADED_POLL_SECONDS", str(cls.degraded_poll_interval))
            ),
            stream_auth_interval=float(
                os.getenv("P04_STREAM_AUTH_SECONDS", str(cls.stream_auth_interval))
            ),
            stream_auth_max_age=float(
                os.getenv("P04_STREAM_AUTH_MAX_AGE", str(cls.stream_auth_max_age))
            ),
            redis_pool_size=int(os.getenv("P04_REDIS_POOL_SIZE", str(cls.redis_pool_size))),
            redis_ttl=int(os.getenv("P04_REDIS_TTL", str(cls.redis_ttl))),
            redis_terminal_ttl=int(
                os.getenv("P04_REDIS_TERMINAL_TTL", str(cls.redis_terminal_ttl))
            ),
            redis_max_batches=int(os.getenv("P04_REDIS_MAX_BATCHES", str(cls.redis_max_batches))),
            redis_max_bytes=int(os.getenv("P04_REDIS_MAX_BYTES", str(cls.redis_max_bytes))),
            memory_user_bytes=int(os.getenv("P45_USER_MEMORY_BYTES", str(cls.memory_user_bytes))),
            memory_project_bytes=int(
                os.getenv("P45_PROJECT_MEMORY_BYTES", str(cls.memory_project_bytes))
            ),
            service_context_tokens=int(
                os.getenv("P1_SERVICE_CONTEXT_TOKENS", str(cls.service_context_tokens))
            ),
            model_context_tokens=int(
                os.getenv("P1_MODEL_CONTEXT_TOKENS", str(cls.model_context_tokens))
            ),
            model_input_tokens=int(os.getenv("P1_MODEL_INPUT_TOKENS", str(cls.model_input_tokens))),
            context_margin_tokens=int(
                os.getenv("P1_CONTEXT_MARGIN_TOKENS", str(cls.context_margin_tokens))
            ),
            context_policy=os.getenv("P2_CONTEXT_POLICY", cls.context_policy),
            schedule_scan_interval=float(
                os.getenv("P1_SCHEDULE_SCAN_INTERVAL", str(cls.schedule_scan_interval))
            ),
            lease_seconds=float(os.getenv("P32_LEASE_SECONDS", str(cls.lease_seconds))),
            lease_heartbeat_interval=float(
                os.getenv("P32_LEASE_HEARTBEAT", str(cls.lease_heartbeat_interval))
            ),
            worker_concurrency=int(
                os.getenv("P32_WORKER_CONCURRENCY", str(cls.worker_concurrency))
            ),
            worker_poll_interval=float(os.getenv("P32_WORKER_POLL", str(cls.worker_poll_interval))),
            worker_db_timeout=float(os.getenv("P32_DB_TIMEOUT", str(cls.worker_db_timeout))),
            run_execution_seconds=float(
                os.getenv("P03_RUN_EXECUTION_SECONDS", str(cls.run_execution_seconds))
            ),
            loop_mode=os.getenv("P03_LOOP_MODE", cls.loop_mode),
            lease_renew_attempts=int(
                os.getenv("P32_RENEW_ATTEMPTS", str(cls.lease_renew_attempts))
            ),
            shutdown_timeout=float(os.getenv("P32_SHUTDOWN_GRACE", str(cls.shutdown_timeout))),
            repair_interval=float(os.getenv("P32_CLEANUP_INTERVAL", str(cls.repair_interval))),
            step_attempts=int(os.getenv("P33_STEP_ATTEMPTS", str(cls.step_attempts))),
            retry_base=float(os.getenv("P33_RETRY_BASE", str(cls.retry_base))),
            retry_cap=float(os.getenv("P33_RETRY_CAP", str(cls.retry_cap))),
            retry_wait=float(os.getenv("P33_RETRY_WAIT", str(cls.retry_wait))),
        )

    @property
    def context_window(self):
        return min(self.service_context_tokens, self.model_context_tokens)

    @property
    def compaction_waterline(self):
        threshold = ceil(self.context_window * Decimal(str(self.compaction_trigger_ratio)))
        return min(self.input_budget, threshold)

    @property
    def compaction_target_input(self):
        target = floor(self.context_window * Decimal(str(self.compaction_target_ratio)))
        return max(0, target - self.model_max_tokens - self.context_margin_tokens)

    def input_limit(self, output_tokens):
        return min(self.context_window - output_tokens, self.model_input_tokens) - (
            self.context_margin_tokens
        )

    @property
    def input_budget(self):
        return self.input_limit(self.model_max_tokens)
