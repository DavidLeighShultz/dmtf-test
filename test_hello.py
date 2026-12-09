import asyncio
import logging
import os
from dotenv import load_dotenv
from livekit import rtc
from livekit.agents import AutoSubscribe, JobContext, JobExecutorType, WorkerOptions, cli


load_dotenv()
logger = logging.getLogger("dtmf-test")
logger.setLevel(logging.INFO)


async def send_dtmf_one_after_wait(room: rtc.Room) -> None:
    logger.info("Connected to room %s. Waiting 12 seconds before sending DTMF 1...", room.name)
    await asyncio.sleep(12)

    if room.local_participant is not None:
        await room.local_participant.publish_dtmf(code=1, digit="1")
        logger.info("Sent DTMF 1.")


async def entrypoint(ctx: JobContext) -> None:
    await ctx.connect(auto_subscribe=AutoSubscribe.AUDIO_ONLY)
    participant = await ctx.wait_for_participant()
    logger.info("Participant joined: %s", participant.identity)
    asyncio.create_task(send_dtmf_one_after_wait(ctx.room))

if __name__ == "__main__":
    cli.run_app(
        WorkerOptions(
            entrypoint_fnc=entrypoint,
            agent_name="voice-assistant",
            job_executor_type=JobExecutorType.THREAD,
            num_idle_processes=0,
            load_fnc=lambda _: 0.0,
        )
    )




