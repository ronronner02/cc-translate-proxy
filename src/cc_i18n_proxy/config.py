"""Environment-based configuration."""
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    listen_port: int
    anthropic_upstream: str
    home: Path
    cache_db_path: Path
    audit_log_dir: Path
    emit_file_dir: Path
    log_protocol_observations: bool
    protocol_observations_path: Path
    listen_host: str = "127.0.0.1"
    upstream_timeout: float = 660.0
    internal_token: str = ""
    inline_response_translation: bool = False
    fail_closed_user: bool = False

    @classmethod
    def from_env(cls) -> "Config":
        home = Path(os.environ.get("CC_I18N_PROXY_HOME", Path.home() / ".cc-i18n-proxy"))
        home.mkdir(mode=0o700, parents=True, exist_ok=True)
        (home / "audit").mkdir(mode=0o700, exist_ok=True)
        emit_file_dir = Path(os.environ.get("CC_I18N_PROXY_EMIT_DIR", home / "emit"))
        emit_file_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        return cls(
            listen_host=os.environ.get("CC_I18N_PROXY_HOST", "127.0.0.1"),
            listen_port=int(os.environ.get("CC_I18N_PROXY_PORT", "8080")),
            anthropic_upstream=os.environ.get("ANTHROPIC_UPSTREAM", "https://api.anthropic.com"),
            home=home,
            cache_db_path=home / "cache.db",
            audit_log_dir=home / "audit",
            emit_file_dir=emit_file_dir,
            log_protocol_observations=os.environ.get("CC_I18N_PROXY_LOG_PROTOCOL", "0") == "1",
            protocol_observations_path=home / "protocol-observations.md",
            upstream_timeout=float(os.environ.get("CC_I18N_UPSTREAM_TIMEOUT", "660")),
            internal_token=os.environ.get("CC_I18N_INTERNAL_TOKEN", ""),
            inline_response_translation=os.environ.get("CC_I18N_INLINE_RESPONSE", "0") == "1",
            fail_closed_user=os.environ.get("CC_I18N_FAIL_CLOSED_USER", "0") == "1",
        )
