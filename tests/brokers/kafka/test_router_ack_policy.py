import pytest

from faststream import AckPolicy
from faststream.confluent import (
    KafkaBroker as ConfluentBroker,
    KafkaRouter as ConfluentRouter,
)
from faststream.kafka import KafkaBroker, KafkaRouter


@pytest.mark.kafka()
def test_kafka_router_subscriber_inherits_broker_ack_policy() -> None:
    router = KafkaRouter()
    subscriber = router.subscriber("orders", group_id="workers")
    explicit = router.subscriber(
        "explicit",
        group_id="workers",
        ack_policy=AckPolicy.ACK,
    )

    broker = KafkaBroker(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)

    assert subscriber.ack_policy is AckPolicy.NACK_ON_ERROR
    assert subscriber._connection_args["enable_auto_commit"] is False
    assert explicit.ack_policy is AckPolicy.ACK
    assert explicit._connection_args["enable_auto_commit"] is False


@pytest.mark.confluent()
def test_confluent_router_subscriber_inherits_broker_ack_policy() -> None:
    router = ConfluentRouter()
    subscriber = router.subscriber("orders", group_id="workers")
    explicit = router.subscriber(
        "explicit",
        group_id="workers",
        ack_policy=AckPolicy.ACK,
    )

    broker = ConfluentBroker(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)

    assert subscriber.ack_policy is AckPolicy.NACK_ON_ERROR
    assert subscriber._connection_data["enable_auto_commit"] is False
    assert explicit.ack_policy is AckPolicy.ACK
    assert explicit._connection_data["enable_auto_commit"] is False
