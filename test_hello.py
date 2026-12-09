import asyncio
import logging
import math
import struct
from dotenv import load_dotenv
from livekit import rtc
from livekit.agents import AutoSubscribe, JobContext, JobExecutorType, WorkerOptions, cli

load_dotenv()
logger = logging.getLogger("audio-answer-test")
logger.setLevel(logging.INFO)

SAMPLE_RATE = 48000
NUM_CHANNELS = 1
SAMPLES_PER_FRAME = 960  # 20ms at 48kHz


async def play_tone_and_keep_open(room: rtc.Room) -> None:
    source = rtc.AudioSource(sample_rate=SAMPLE_RATE, num_channels=NUM_CHANNELS)
    track = rtc.LocalAudioTrack.create_audio_track("agent-audio", source)
    options = rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_MICROPHONE)
    publication = await room.local_participant.publish_track(track, options)
    logger.info("Published audio track: %s", publication.sid)

    # Play a gentle 440Hz tone for 2 seconds (100 x 20ms frames)
    freq = 440.0
    amplitude = 3000
    for i in range(100):
        samples = []
        for s in range(SAMPLES_PER_FRAME):
            t = (i * SAMPLES_PER_FRAME + s) / SAMPLE_RATE
            val = int(amplitude * math.sin(2.0 * math.pi * freq * t))
            samples.append(val)
        pcm_bytes = struct.pack(f"<{len(samples)}h", *samples)
        frame = rtc.AudioFrame(
            data=pcm_bytes,
            sample_rate=SAMPLE_RATE,
            num_channels=NUM_CHANNELS,
            samples_per_channel=SAMPLES_PER_FRAME,
        )
        await source.capture_frame(frame)
        await asyncio.sleep(0.02)

    logger.info("Finished playing test tone. Keeping call active for 20s...")
    await asyncio.sleep(20)


async def entrypoint(ctx: JobContext) -> None:
    await ctx.connect(auto_subscribe=AutoSubscribe.AUDIO_ONLY)
    participant = await ctx.wait_for_participant()
    logger.info("Participant joined: %s", participant.identity)
    await play_tone_and_keep_open(ctx.room)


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





