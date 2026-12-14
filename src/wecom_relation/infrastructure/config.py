"""从环境变量和当前工作目录的 .env 文件读取外部服务配置。"""

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv(dotenv_path=os.path.join(os.getcwd(), ".env"))


def _required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


@dataclass(frozen=True)
class MongoSettings:
    host: str
    port: int
    db: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> "MongoSettings":
        return cls(
            host=_required_env("MONGO_HOST"),
            port=int(os.environ.get("MONGO_PORT", "27017")),
            db=_required_env("MONGO_DB"),
            user=_required_env("MONGO_USER"),
            password=_required_env("MONGO_PASSWORD"),
        )


