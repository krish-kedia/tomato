"""Core application configuration loaded from environment variables."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for Tomato backend."""

    model_config = SettingsConfigDict(
        env_file=(".env", ".env.local"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Tomato Delivery API"
    environment: str = "development"
    log_level: str = "INFO"

    # Database & Redis
    database_url: str = Field(
        default="postgresql+asyncpg://postgres:postgres@localhost:5432/tomato"
    )
    redis_url: str = Field(default="redis://localhost:6379/0")

    # Security & Webhooks
    jwt_secret: str = Field(default="dev-insecure-jwt-secret-change-in-production")
    jwt_algorithm: str = "HS256"
    jwt_exp_minutes: int = 60 * 24
    webhook_secret: str = Field(default="whsec_aiopen_r2_test")

    # Eval test hooks
    enable_eval_hooks: bool = Field(default=False)

    # Queue mode: "auto" | "vercel" | "redis"
    queue_backend: str = Field(default="auto")
    vercel_queue_region: str | None = Field(default=None)

    # Dispatch & Delivery defaults
    base_delivery_offering: float = 40.00
    dispatch_initial_radius_km: float = 5.0
    dispatch_max_radius_km: float = 15.0
    dispatch_rebroadcast_seconds: int = 30
    dispatch_boost_after_seconds: int = 300
    dispatch_boost_multiplier: float = 1.20
    rider_offline_ttl_seconds: int = 60
    customer_full_refund_seconds: int = 120
    default_city_speed_kmh: float = 24.0
    sse_max_connection_seconds: int = 270

    # AI Support (Gemini)
    gemini_api_key: str | None = Field(default=None)
    gemini_model: str = Field(default="gemini-3.5-flash-lite")

    # Rate limiting
    rate_limit_enabled: bool = Field(default=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings instance."""
    return Settings()
