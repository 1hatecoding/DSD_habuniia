from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    instance_name: str = "auth-service-local"
    database_url: str = "postgresql+asyncpg://auth_user:auth_pass@auth-db:5432/auth_db"
    redis_url: str = "redis://redis:6379/0"
    session_ttl_seconds: int = 86400

    class Config:
        env_file = ".env"
        extra = "ignore"


settings = Settings()
