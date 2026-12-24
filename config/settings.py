import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")


class Settings:
    APP_NAME = os.getenv("APP_NAME", "Ride Analytics")
    APP_ENV = os.getenv("APP_ENV", "local")

    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_PORT = int(os.getenv("DB_PORT", "5432"))
    DB_NAME = os.getenv("DB_NAME", "ride_analytics")
    DB_USER = os.getenv("DB_USER", "ride_admin")
    DB_PASSWORD = os.getenv("DB_PASSWORD", "")

    DB_CONNECT_TIMEOUT = int(os.getenv("DB_CONNECT_TIMEOUT", "10"))

    @property
    def database_url(self):
        from psycopg.conninfo import make_conninfo

        return make_conninfo(
            host=self.DB_HOST,
            port=self.DB_PORT,
            dbname=self.DB_NAME,
            user=self.DB_USER,
            password=self.DB_PASSWORD,
            connect_timeout=self.DB_CONNECT_TIMEOUT,
        )


settings = Settings()
