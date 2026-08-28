"""Configuration, resolved once from the environment."""

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # --- HTTP server ---
    HOST: str = "0.0.0.0"
    PORT: int = 8000

    # --- Signature verification ---
    # Empty secret disables verification. That is fine for local runs and a
    # liability in production, so /health reports which mode is active.
    WEBHOOK_SECRET: str = ""
    # Reject signed requests whose timestamp is older than this. Without a
    # freshness bound a captured request stays replayable forever.
    SIGNATURE_TOLERANCE_SECONDS: int = 300

    # --- Deduplication ---
    # The cache is the fast path. The database primary key is the guarantee.
    DEDUPE_CACHE_TTL_SECONDS: int = 86_400
    DEDUPE_CACHE_MAX_ENTRIES: int = 100_000

    # --- Delivery ---
    DELIVERY_MAX_ATTEMPTS: int = 5
    DELIVERY_BASE_BACKOFF_SECONDS: float = 0.5
    DELIVERY_MAX_BACKOFF_SECONDS: float = 30.0

    # --- Reconciler ---
    # Webhooks are best-effort: senders retry a few times and then give up.
    # The reconciler is what turns that into an actual delivery guarantee.
    RECONCILE_ENABLED: bool = True
    RECONCILE_INTERVAL_SECONDS: int = 300
    RECONCILE_LOOKBACK_SECONDS: int = 3_600

    # --- Storage ---
    DATABASE_PATH: Path = BASE_DIR / "data" / "events.db"


settings = Settings()
settings.DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
