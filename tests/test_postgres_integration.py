import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from workflow_ipc.database import Database
from workflow_ipc.mailbox import Mailbox
from workflow_ipc.messages import Envelope

pytestmark = [pytest.mark.integration, pytest.mark.postgres]


def test_postgres_durable_mailbox_and_competing_consumers():
    url = os.getenv("POSTGRES_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set POSTGRES_TEST_DATABASE_URL to a disposable PostgreSQL database")
    box = Mailbox(Database(url), "test-" + str(uuid4()))
    message = Envelope.json("start", "caller", {})
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert sum(pool.map(lambda _: box.put(message), range(20))) == 1
        deliveries = list(pool.map(lambda _: box.claim(), range(20)))
    claimed = [delivery for delivery in deliveries if delivery is not None]
    assert len(claimed) == 1
    box.ack(claimed[0])
    assert Mailbox(Database(url), box.name).claim() is None
