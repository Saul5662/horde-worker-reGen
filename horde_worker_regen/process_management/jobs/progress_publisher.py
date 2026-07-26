"""Relaying per-node generation progress to the AI Horde.

An inference process reports which node of a workflow it is executing; this publishes those
reports to ``POST /v2/generate/progress``, where the horde fans them out to whoever is
watching the request. It exists so a requester can see a ComfyUI-style view of their job
instead of a queue position.

Three properties matter more than completeness here:

* **It can never fail a job.** Every publish is fire-and-forget, every error is swallowed, and
  the queue is bounded - a horde that is slow, down, or rejecting these must cost the worker
  nothing but dropped progress.
* **It coalesces.** A node stream is chatty (every sampling step of every node), and the horde
  caps what it accepts per job anyway, so redundant events are dropped here rather than sent
  and rejected. The child processes are deliberately not throttled: only this module knows
  what the horde will take.
* **It stays torch-free.** This runs in the orchestrator process, which must never import
  ``hordelib.api`` (see ``AGENTS.md`` and the orchestrator import tripwire test), so node
  phases cross the process boundary as plain strings.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass

import aiohttp
from loguru import logger

PROGRESS_ENDPOINT_PATH = "v2/generate/progress"

# Matches the horde's own per-job budget: publishing faster only burns requests to be dropped
# at the other end.
MAX_EVENTS_PER_SECOND_PER_JOB = 4
_MIN_INTERVAL_SECONDS = 1.0 / MAX_EVENTS_PER_SECOND_PER_JOB

# Bounded so a stalled horde cannot grow this without limit. Progress is disposable: when the
# queue is full the oldest event is dropped, because the newest one is the true state.
MAX_QUEUE_SIZE = 256

PUBLISH_TIMEOUT_SECONDS = 5

# Phases which must always go out, even inside the coalescing window: they are transitions a
# viewer would otherwise never see, rather than repeated step counts.
_UNTHROTTLED_PHASES = frozenset({"executed", "cached", "error"})


@dataclass(slots=True)
class NodeProgressEvent:
    """One node's execution state, ready to publish."""

    job_id: str
    node_title: str
    phase: str
    class_type: str | None = None
    current_step: int | None = None
    total_steps: int | None = None
    error_summary: str | None = None
    node_index: int | None = None
    node_count: int | None = None


class ProgressPublisher:
    """Publishes node progress for running jobs, at a rate the horde will accept."""

    def __init__(self, horde_url: str, api_key: str) -> None:
        """Create a publisher for one worker.

        Args:
            horde_url: The horde API base URL, e.g. ``https://aihorde.net/api/``.
            api_key: The worker's API key; the horde authenticates the publish with it and
                checks that this worker actually holds the job.
        """
        self._horde_url = horde_url.rstrip("/")
        self._api_key = api_key
        self._queue: asyncio.Queue[NodeProgressEvent] = asyncio.Queue(maxsize=MAX_QUEUE_SIZE)
        self._last_sent_at: dict[str, float] = {}
        self._task: asyncio.Task | None = None
        self._dropped = 0

    @property
    def endpoint(self) -> str:
        """The full progress endpoint URL."""
        return f"{self._horde_url}/{PROGRESS_ENDPOINT_PATH}"

    def start(self, session: aiohttp.ClientSession) -> None:
        """Begin publishing in the background using the worker's shared HTTP session."""
        if self._task is not None:
            return
        self._task = asyncio.create_task(self._publish_loop(session))

    async def stop(self) -> None:
        """Stop publishing. Outstanding events are abandoned, not flushed."""
        if self._task is None:
            return
        self._task.cancel()
        # Shutdown must not raise, whether the task ended in cancellation or in an error it
        # never got the chance to report.
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await self._task
        self._task = None

    def submit(self, event: NodeProgressEvent) -> None:
        """Queue an event, dropping it rather than blocking or raising.

        Safe to call from the message-dispatch path: it never awaits, never raises, and never
        applies backpressure to the caller.
        """
        if self._should_coalesce(event):
            return
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            # Drop the oldest: a viewer wants the current state, not the backlog.
            try:
                self._queue.get_nowait()
                self._queue.put_nowait(event)
            except (asyncio.QueueEmpty, asyncio.QueueFull):
                self._dropped += 1
        except Exception as queue_error:  # noqa: BLE001 - progress must never propagate
            logger.trace(f"Could not queue node progress: {queue_error}")

    def forget_job(self, job_id: str) -> None:
        """Drop the rate-limit bookkeeping for a finished job."""
        self._last_sent_at.pop(job_id, None)

    def _should_coalesce(self, event: NodeProgressEvent) -> bool:
        """Whether this event is close enough behind the last one to be redundant."""
        if event.phase in _UNTHROTTLED_PHASES:
            # Deliberately does not touch the window. A transition is exempt from throttling,
            # so letting it restart the clock would have it throttle the step updates instead -
            # on a fast graph the transitions alone would starve them out entirely.
            return False
        now = time.monotonic()
        last = self._last_sent_at.get(event.job_id)
        if last is not None and (now - last) < _MIN_INTERVAL_SECONDS:
            return True
        self._last_sent_at[event.job_id] = now
        return False

    async def _publish_loop(self, session: aiohttp.ClientSession) -> None:
        """Drain the queue, publishing one event at a time."""
        while True:
            event = await self._queue.get()
            try:
                await self._publish(session, event)
            except asyncio.CancelledError:
                raise
            except Exception as publish_error:  # noqa: BLE001 - progress must never propagate
                logger.trace(f"Could not publish node progress: {publish_error}")

    async def _publish(self, session: aiohttp.ClientSession, event: NodeProgressEvent) -> None:
        """Send one event. Failures are logged at trace level and otherwise ignored."""
        node: dict[str, object] = {
            "id": event.node_title,
            "title": event.node_title,
            "phase": event.phase,
        }
        if event.class_type is not None:
            node["class_type"] = event.class_type
        if event.node_index is not None:
            node["index"] = event.node_index
        if event.node_count is not None:
            node["count"] = event.node_count

        payload: dict[str, object] = {"id": event.job_id, "type": "node", "node": node}
        if event.current_step is not None and event.total_steps is not None:
            payload["step"] = {"current": event.current_step, "total": event.total_steps}
        if event.error_summary is not None:
            payload["error"] = event.error_summary

        async with session.post(
            self.endpoint,
            json=payload,
            headers={"apikey": self._api_key, "Client-Agent": "horde-worker-reGen:progress"},
            timeout=aiohttp.ClientTimeout(total=PUBLISH_TIMEOUT_SECONDS),
        ) as response:
            if response.status >= 400:
                # A 403/404 here means the job is no longer ours or no longer exists, which is
                # normal at the end of a job; nothing to recover, so just note it.
                logger.trace(f"Progress endpoint returned {response.status} for job {event.job_id}")

    async def publish_job_state(
        self,
        session: aiohttp.ClientSession,
        job_id: str,
        state: str,
    ) -> None:
        """Publish a job-level state change (accepted, running, uploading, done, faulted)."""
        try:
            async with session.post(
                self.endpoint,
                json={"id": job_id, "type": "job", "state": state},
                headers={"apikey": self._api_key, "Client-Agent": "horde-worker-reGen:progress"},
                timeout=aiohttp.ClientTimeout(total=PUBLISH_TIMEOUT_SECONDS),
            ) as response:
                if response.status >= 400:
                    logger.trace(f"Progress endpoint returned {response.status} for job {job_id}")
        except Exception as publish_error:  # noqa: BLE001 - progress must never propagate
            logger.trace(f"Could not publish job state: {publish_error}")
