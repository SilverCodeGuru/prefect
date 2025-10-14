import asyncio
from prefect.workers.process import ProcessWorker

from prefect.client.orchestration import get_client
from prefect.server.schemas.actions import WorkPoolCreate

from worker.flow import deploy_hello_world

WORK_POOL_NAME = "my-work-pool"

def start_worker_pool():
    worker = ProcessWorker(WORK_POOL_NAME, create_pool_if_not_found=False, limit=10)
    asyncio.run(worker.start())


async def create_work_pool():
    async with get_client() as client:
        work_pool = WorkPoolCreate(
            name=WORK_POOL_NAME,
            type="process"
        )
        await client.create_work_pool(work_pool)
        print("Work pool created successfully.")


if __name__ == "__main__":
    # create workpool
    # asyncio.run(create_work_pool())

    # create deployments
    asyncio.run(deploy_hello_world(WORK_POOL_NAME,"hello-world", "0 * * * *", ["test"]))

    # run the work pool
    start_worker_pool()


