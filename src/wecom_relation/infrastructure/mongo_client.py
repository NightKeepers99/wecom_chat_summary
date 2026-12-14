"""MongoDB 连接、数据库句柄与连通性检查。"""

from pymongo import MongoClient

from wecom_relation.infrastructure.config import MongoSettings


class MongoConnection:
    """封装数据库连接；获取数据库或集合句柄本身不会创建集合。"""

    def __init__(self, client, db_name: str):
        self.client = client
        self.db_name = db_name

    @property
    def db(self):
        return self.client[self.db_name]

    @classmethod
    def from_settings(cls, settings: MongoSettings) -> "MongoConnection":
        client = MongoClient(
            host=settings.host,
            port=settings.port,
            username=settings.user,
            password=settings.password,
            authSource=settings.db,
            connectTimeoutMS=5000,
            serverSelectionTimeoutMS=5000,
        )
        return cls(client=client, db_name=settings.db)

    def ping(self) -> bool:
        result = self.client.admin.command("ping")
        if not result.get("ok"):
            raise ConnectionError("MongoDB ping failed")
        return True
