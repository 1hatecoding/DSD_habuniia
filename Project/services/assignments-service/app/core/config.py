from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    mongo_uri: str = (
        "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/assignments_db"
        "?replicaSet=rs0&readPreference=primaryPreferred&w=majority"
        "&wtimeoutMS=3000&serverSelectionTimeoutMS=3000"
    )
    mongo_db_name: str = "assignments_db"
    rabbitmq_url: str = "amqp://tutor:tutorpass@rabbitmq:5672/"
    rabbitmq_exchange: str = "antontutorplus.events"
    rabbitmq_queue: str = "assignment_events"
    redis_url: str = "redis://redis:6379/0"

    class Config:
        env_file = ".env"
        extra = "ignore"


settings = Settings()
