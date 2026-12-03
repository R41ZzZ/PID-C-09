import json

from pymongo.collection import Collection


class MongoRawEventStore:
    def __init__(self, collection: Collection[dict[str, object]]) -> None:
        self._collection = collection

    def store(self, payload: bytes) -> None:
        try:
            event = json.loads(payload)
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            raise ValueError("MQTT payload must be valid JSON") from error

        if not isinstance(event, dict):
            raise ValueError("MQTT payload must contain a JSON object")

        self._collection.insert_one(event)
