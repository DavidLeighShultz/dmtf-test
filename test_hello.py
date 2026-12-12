import asyncio
import logging
import os
import time

from dotenv import load_dotenv
from livekit import rtc
from livekit.agents import (
    AutoSubscribe,
    JobContext,
    WorkerOptions,
    cli,
)
from livekit.plugins import google

load_dotenv()
logger = logging.getLogger("dtmf-test-worker")

AGENT_NAME = os.getenv("LIVEKIT_AGENT_NAME", "voice-assistant").strip() or "voice-assistant"
DTMF_DIGIT = os.getenv("DTMF_DIGIT", "1").strip() or "1"
DTMF_DELAY_SEC = float(os.getenv("DTMF_DELAY_SEC", "20.0"))
POST_DTMF_PAUSE_SEC = float(os.getenv("POST_DTMF_PAUSE_SEC", "5.0"))
GREETING_TEXT = "Hello."

DTMF_CODE_MAP = {
    "0": 0,
    "1": 1,
    "2": 2,
    "3": 3,
    "4": 4,
    "5": 5,
    "6": 6,
    "7": 7,
    "8": 8,
    "9": 9,
    "*": 10,
    "#": 11,
}


async def _stream_silence(
    audio_source: rtc.AudioSource,
    speaking_event: asyncio.Event,
    sample_rate: int = 48000,
    num_channels: int = 1,
) -> None:
    """Streams lightweight 20ms silent PCM frames when not speaking."""
    frame_duration = 0.02
    samples_per_channel = int(sample_rate * frame_duration)
    silent_bytes = b"\x00\x00" * (samples_per_channel * num_channels)
    frame = rtc.AudioFrame(
        data=silent_bytes,
        sample_rate=sample_rate,
        num_channels=num_channels,
        samples_per_channel=samples_per_channel,
    )

    while True:
        if speaking_event.is_set():
            await asyncio.sleep(frame_duration)
            continue
        await audio_source.capture_frame(frame)
        await asyncio.sleep(frame_duration)


async def _speak_text_once(
    audio_source: rtc.AudioSource,
    text: str,
    speaking_event: asyncio.Event,
    sample_rate: int = 48000,
) -> None:
    """Synthesizes short spoken text via Google TTS at 48kHz and pushes audio frames."""
    tts = google.TTS(sample_rate=sample_rate)
    speaking_event.set()
    try:
        async for audio_event in tts.synthesize(text):
            if audio_event.frame is not None:
                await audio_source.capture_frame(audio_event.frame)
    finally:
        speaking_event.clear()
        await tts.aclose()


async def _send_dtmf_pause_and_greet(
    room: rtc.Room,
    audio_source: rtc.AudioSource,
    speaking_event: asyncio.Event,
    sample_rate: int,
    digit: str,
    delay_sec: float,
    pause_sec: float,
    greeting: str,
) -> None:
    code = DTMF_CODE_MAP.get(digit)
    if code is None:
        logger.warning("Unsupported DTMF digit '%s'; skipping.", digit)
        return

    if delay_sec > 0:
        logger.info("Waiting %.1fs before sending DTMF '%s'...", delay_sec, digit)
        await asyncio.sleep(delay_sec)

    if room.local_participant is None:
        logger.warning("Local participant not available; could not send DTMF '%s'.", digit)
        return

    await room.local_participant.publish_dtmf(code=code, digit=digit)
    logger.info("Sent DTMF '%s' (code=%d) once in room '%s'.", digit, code, room.name)

    if pause_sec > 0:
        logger.info("Pausing %.1fs after DTMF before greeting...", pause_sec)
        await asyncio.sleep(pause_sec)

    logger.info("Speaking greeting: %s", greeting)
    await _speak_text_once(audio_source, greeting, speaking_event, sample_rate=sample_rate)
    logger.info("Greeting finished.")


async def entrypoint(ctx: JobContext) -> None:
    start_ts = time.monotonic()
    await ctx.connect(auto_subscribe=AutoSubscribe.AUDIO_ONLY)

    if not ctx.room.remote_participants:
        try:
            await asyncio.wait_for(ctx.wait_for_participant(), timeout=25.0)
        except asyncio.TimeoutError:
            logger.info("No remote participant joined within 25s.")
            return

    sample_rate = 48000
    num_channels = 1
    speaking_event = asyncio.Event()
    audio_source = rtc.AudioSource(sample_rate=sample_rate, num_channels=num_channels)
    track = rtc.LocalAudioTrack.create_audio_track("dtmf-test-audio", audio_source)
    await ctx.room.local_participant.publish_track(
        track,
        rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_MICROPHONE),
    )

    audio_task = asyncio.create_task(
        _stream_silence(
            audio_source=audio_source,
            speaking_event=speaking_event,
            sample_rate=sample_rate,
            num_channels=num_channels,
        )
    )
    flow_task = asyncio.create_task(
        _send_dtmf_pause_and_greet(
            ctx.room,
            audio_source,
            speaking_event,
            sample_rate,
            DTMF_DIGIT,
            DTMF_DELAY_SEC,
            POST_DTMF_PAUSE_SEC,
            GREETING_TEXT,
        )
    )

    disconnected_event = asyncio.Event()

    @ctx.room.on("disconnected")
    def _on_disconnected(*_args) -> None:
        disconnected_event.set()

    try:
        await disconnected_event.wait()
    finally:
        for task in (flow_task, audio_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(flow_task, audio_task, return_exceptions=True)
        elapsed = time.monotonic() - start_ts
        logger.info("Call finished in %.1fs for room '%s'.", elapsed, ctx.room.name)


if __name__ == "__main__":
    cli.run_app(
        WorkerOptions(
            entrypoint_fnc=entrypoint,
            agent_name=AGENT_NAME,
        )
    )
