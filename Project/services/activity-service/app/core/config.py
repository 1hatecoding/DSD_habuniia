from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql+asyncpg://activity_user:activity_pass@activity-db:5432/activity_db"
    rabbitmq_url: str = "amqp://tutor:tutorpass@rabbitmq:5672/"
    rabbitmq_exchange: str = "antontutorplus.events"
    rabbitmq_queue: str = "assignment_events"

    class Config:
        env_file = ".env"
        extra = "ignore"


settings = Settings()
