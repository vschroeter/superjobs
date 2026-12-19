"""A broker blip while publishing observations neither fails the handler nor strands its resource."""

import asyncio

from superjobs import HandlerCatalog, InMemoryTransport, Job, JobContext, SuperJobs


class Blip(InMemoryTransport):
    failures = 3

    async def publish_observations(self, *args, **kwargs):
        if self.failures:
            self.failures -= 1
            raise TimeoutError("nats: timeout")
        return await super().publish_observations(*args, **kwargs)


async def test_transient_observation_failures_are_retried_and_the_resource_released() -> None:
    backend = Blip()
    job = Job("blip.resource", result=str)
    handlers = HandlerCatalog()

    @handlers.handler(job, resources={"blip.gpu": 1})
    async def run(context: JobContext[None]) -> str:
        try:
            for done in range(1, 6):
                await context.progress(done, 5)
                await asyncio.sleep(0.15)  # lets the background batcher hit the blip
            return "accepted"
        finally:
            context.acknowledge_resource_cleanup()

    runtime = SuperJobs(transport=backend, handlers=handlers, resource_capacities={"blip.gpu": 1})
    await runtime.start()
    try:
        handle = await runtime.client(job).submit()
        assert await asyncio.wait_for(handle.result(), 5) == "accepted"
        assert backend.failures == 0
        snapshot = await runtime.resources.snapshot()
        assert all(record.owner is None for record in snapshot.resources)
    finally:
        await asyncio.wait_for(runtime.stop(graceful=False), 2)


async def test_a_final_flush_blip_still_releases_the_resource() -> None:
    backend = Blip()
    backend.failures = 0
    job = Job("blip.final", result=str)
    handlers = HandlerCatalog()

    @handlers.handler(job, resources={"blip.final": 1})
    async def run(context: JobContext[None]) -> str:
        await context.progress(1, 1)
        backend.failures = 50  # every remaining publish fails
        context.acknowledge_resource_cleanup()
        return "accepted"

    runtime = SuperJobs(transport=backend, handlers=handlers, resource_capacities={"blip.final": 1})
    await runtime.start()
    try:
        handle = await runtime.client(job).submit()
        assert await asyncio.wait_for(handle.result(), 5) == "accepted"
        snapshot = await runtime.resources.snapshot()
        assert all(record.owner is None for record in snapshot.resources)
    finally:
        await asyncio.wait_for(runtime.stop(graceful=False), 2)
