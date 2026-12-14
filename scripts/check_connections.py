import os

from openai import OpenAI

from wecom_relation.infrastructure.config import MongoSettings
from wecom_relation.infrastructure.mongo_client import MongoConnection


def main():
    mongo = MongoConnection.from_settings(MongoSettings.from_env())
    mongo.ping()
    db = mongo.db
    collection_names = set(db.list_collection_names())
    print(f"MONGO_OK db={db.name} message_collection={'message' in collection_names}")
    if "message" in collection_names:
        print(f"MESSAGE_COUNT {db.message.estimated_document_count()}")

    model = os.getenv("QWEN_MODEL", "qwen3.7-flash")
    client = OpenAI(
        api_key=os.getenv("QWEN_API_KEY"),
        base_url=os.getenv(
            "QWEN_BASE_URL",
            "https://maas.qianwenaiapi.com/compatible-mode/v1",
        ),
    )
    completion = client.chat.completions.create(
        model=model,
        messages=[{"role": "user", "content": "你好"}],
    )
    content = completion.choices[0].message.content
    print(f"QWEN_OK model={model} content={content.strip()[:50]}")


if __name__ == "__main__":
    main()
