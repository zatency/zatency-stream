import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    app_name: str = "zatency-stream"
    version: str = "0.1.0"
    bind_host: str = os.getenv("BIND_HOST", "0.0.0.0")
    bind_port: int = int(os.getenv("BIND_PORT", "8083"))
    gateway_api_key: str = os.getenv("STREAM_GATEWAY_KEY", "").strip()
    graph_sink_url: str = os.getenv("ZATENCY_GRAPH_URL", "").strip()
    graph_sink_key: str = os.getenv("GRAPH_GATEWAY_KEY", "").strip()
    chunk_max_chars: int = int(os.getenv("CHUNK_MAX_CHARS", "800"))


settings = Settings()
