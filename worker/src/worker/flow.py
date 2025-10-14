from pathlib import Path
from prefect import flow

from prefect.client.schemas.actions import DeploymentScheduleCreate
from prefect.client.schemas.schedules import CronSchedule

@flow(log_prints=True)
def hello_world():
    print("hello world")


async def deploy_hello_world(
    work_pool_name: str,
    name: str,
    frequency: str,
    tags: list[str],
):
    schedules = [DeploymentScheduleCreate(schedule=CronSchedule(cron=frequency), active=True)]
    flow_source = await hello_world.from_source(
        source=Path(__file__).parent, entrypoint=f"{Path(__file__).name}:hello_world"
    )
    await flow_source.deploy(
        work_pool_name=work_pool_name,
        name=name,
        schedules=schedules,
        tags=tags,
    )
