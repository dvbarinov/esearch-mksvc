import os

from fastapi import FastAPI
from elasticsearch import AsyncElasticsearch
from elasticsearch.exceptions import ConnectionTimeout, NotFoundError
from aiokafka import AIOKafkaConsumer
import asyncio
import json
import logging

logging.basicConfig(level=logging.INFO)
app = FastAPI()

# Настройки из env
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
ES_INDEX_NAME = "products"

es = AsyncElasticsearch(ELASTICSEARCH_URL)

@app.on_event("startup")
async def startup_event():
    global es
    es = AsyncElasticsearch(ELASTICSEARCH_URL)

    # Ждём, пока Elasticsearch станет доступен
    for i in range(30):  # максимум 30 попыток (~60 сек)
        try:
            await es.ping()
            logging.info("✅ Подключились к Elasticsearch")
            break
        except (ConnectionTimeout, NotFoundError):
            logging.warning(f"⏳ Elasticsearch недоступен, попытка {i + 1}/30...")
            await asyncio.sleep(2)
    else:
        raise RuntimeError("❌ Не удалось подключиться к Elasticsearch")

    # Создаём индекс при старте (если не существует)
    index_name = ES_INDEX_NAME
    if not await es.indices.exists(index=index_name):
        # ... ваш маппинг с morphology и синонимами ...
        await es.indices.create(index=index_name)
        logging.info(f"Создан индекс '{index_name}' с Morfologik + синонимами")

    # Запуск Kafka consumer в фоне
    asyncio.create_task(consume_kafka_events())

async def consume_kafka_events():
    consumer = AIOKafkaConsumer(
        "product.events",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="search-group",
        auto_offset_reset="earliest"
    )
    await consumer.start()
    try:
        async for msg in consumer:
            try:
                event = json.loads(msg.value.decode('utf-8'))
                doc_id = event.get("product_id")
                if not doc_id:
                    continue

                # Индексируем документ
                await es.index(
                    index="products",
                    id=doc_id,
                    document={
                        "title": event.get("name", ""),
                        "content": event.get("description", ""),
                        "category": event.get("category", ""),
                        "price": event.get("price", 0)
                    }
                )
                logging.info(f"Индексирован товар: {doc_id}")
            except Exception as e:
                logging.error(f"Ошибка при обработке события: {e}")
    finally:
        await consumer.stop()

@app.get("/search")
async def search(q: str = ""):
    resp = await es.search(
        index="products",
        query={"multi_match": {"query": q, "fields": ["title^2", "content"]}}
    )
    return {
        "results": [
            {
                "id": hit["_id"],
                "title": hit["_source"]["title"],
                "content": hit["_source"]["content"]
            }
            for hit in resp["hits"]["hits"]
        ]
    }

@app.get("/health")
async def health():
    return {"status": "ok"}
