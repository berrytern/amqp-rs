import asyncio
import uuid

import pytest
from amqp_rs import (
    AsyncEventbus,
    BatchPublishError,
    Config,
    ConfigOptions,
    QoSConfig,
)


@pytest.mark.asyncio
async def test_publish_batch_error_reports_per_index_exceptions():
    uid = uuid.uuid4().hex[:8]
    opts = ConfigOptions(
        queue_name=f"q_bpe_{uid}",
        rpc_exchange_name=f"re_bpe_{uid}",
        rpc_queue_name=f"rq_bpe_{uid}",
        fail_fast_on_disconnect=True,
    )
    cfg = Config("127.0.0.1", 19999, "guest", "guest", "/", opts, None)
    bus = AsyncEventbus(cfg, QoSConfig.default())
    await asyncio.sleep(0.15)

    with pytest.raises(BatchPublishError) as exc_info:
        await bus.publish_batch(
            "nonexistent_ex",
            "rk",
            [b"a", b"b", b"c"],
            command_timeout=1,
        )

    err = exc_info.value
    assert "3/3" in str(err)
    assert isinstance(err.failures, dict)
    assert list(err.failures.keys()) == [0, 1, 2]
    assert all(isinstance(v, Exception) for v in err.failures.values())

    await bus.dispose()
