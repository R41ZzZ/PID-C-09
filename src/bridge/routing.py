def forward_event(producer, topic: str, event: dict):
    return producer.send(
        topic,
        key=event["device_id"],
        value=event,
    ).get(timeout=10)
