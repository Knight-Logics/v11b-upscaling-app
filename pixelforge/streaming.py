"""Bounded 3-stage producer-consumer streaming pipeline for PixelForge AI.

Overlaps FFmpeg decode (+ optional DIS motion-compensated deinterlacing),
GPU inference, and FFmpeg encode stdin writes using bounded queues so memory
stays strictly O(queue_size) frames while keeping the GPU saturated.
"""

from __future__ import annotations

from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from typing import Callable, TypeVar

TIn = TypeVar("TIn")
TOut = TypeVar("TOut")

# 4 MB pipe buffer size reduces Windows anonymous-pipe syscall overhead on
# high-resolution rawvideo frames (e.g. 4K yuv444p16le = 49.8 MB/frame).
STREAM_PIPE_BUFSIZE = 4 * 1024 * 1024

_SENTINEL = object()


def _put_bounded(q: Queue, item: object, abort_event: Event, stop_event: Event | None) -> bool:
    """Put *item* onto *q* without deadlocking if abort/cancel fires."""
    while not abort_event.is_set():
        if stop_event is not None and stop_event.is_set():
            return False
        try:
            q.put(item, timeout=0.05)
            return True
        except Full:
            continue
    return False


def _get_bounded(q: Queue, abort_event: Event, stop_event: Event | None) -> tuple[bool, object]:
    """Get an item from *q* without deadlocking if abort/cancel fires."""
    while not abort_event.is_set():
        if stop_event is not None and stop_event.is_set():
            return False, None
        try:
            return True, q.get(timeout=0.05)
        except Empty:
            continue
    return False, None


def run_streaming_pipeline(
    *,
    decode_frame: Callable[[], TIn | None],
    infer_frame: Callable[[TIn], TOut],
    encode_frame: Callable[[TOut], None],
    stop_event: Event | None = None,
    queue_size: int = 3,
    on_frame_done: Callable[[int], None] | None = None,
    on_abort: Callable[[], None] | None = None,
) -> int:
    """Run a 3-stage threaded streaming pipeline and return frames processed.

    Stage 1 (decoder thread): calls ``decode_frame()`` until it returns ``None``.
    Stage 2 (inference thread): calls ``infer_frame(frame)`` on each decoded item.
    Stage 3 (calling thread): calls ``encode_frame(result)`` and ``on_frame_done(count)``.

    Any exception in any stage (or ``stop_event`` being set) aborts all stages
    cleanly, optionally invokes ``on_abort()`` to unblock I/O pipes, joins the
    worker threads, and re-raises the first error.
    """
    max_q = max(1, int(queue_size))
    in_queue: Queue = Queue(maxsize=max_q)
    out_queue: Queue = Queue(maxsize=max_q)
    abort_event = Event()
    err_lock = Lock()
    first_error: list[BaseException] = []
    aborted_called = Event()

    def _trigger_abort(exc: BaseException | None = None) -> None:
        if exc is not None:
            with err_lock:
                if not first_error:
                    first_error.append(exc)
        abort_event.set()
        if on_abort is not None and not aborted_called.is_set():
            aborted_called.set()
            try:
                on_abort()
            except Exception:
                pass

    def _decode_worker() -> None:
        try:
            while not abort_event.is_set():
                if stop_event is not None and stop_event.is_set():
                    _trigger_abort(RuntimeError("Canceled by user"))
                    return
                frame = decode_frame()
                if frame is None:
                    _put_bounded(in_queue, _SENTINEL, abort_event, stop_event)
                    return
                if not _put_bounded(in_queue, frame, abort_event, stop_event):
                    if stop_event is not None and stop_event.is_set():
                        _trigger_abort(RuntimeError("Canceled by user"))
                    return
        except BaseException as exc:
            _trigger_abort(exc)

    def _infer_worker() -> None:
        try:
            while not abort_event.is_set():
                if stop_event is not None and stop_event.is_set():
                    _trigger_abort(RuntimeError("Canceled by user"))
                    return
                ok, item = _get_bounded(in_queue, abort_event, stop_event)
                if not ok:
                    if stop_event is not None and stop_event.is_set():
                        _trigger_abort(RuntimeError("Canceled by user"))
                    return
                if item is _SENTINEL:
                    _put_bounded(out_queue, _SENTINEL, abort_event, stop_event)
                    return
                result = infer_frame(item)  # type: ignore[arg-type]
                if not _put_bounded(out_queue, result, abort_event, stop_event):
                    if stop_event is not None and stop_event.is_set():
                        _trigger_abort(RuntimeError("Canceled by user"))
                    return
        except BaseException as exc:
            _trigger_abort(exc)

    t_decode = Thread(target=_decode_worker, name="pixelforge-stream-decode", daemon=True)
    t_infer = Thread(target=_infer_worker, name="pixelforge-stream-infer", daemon=True)
    t_decode.start()
    t_infer.start()

    processed = 0
    try:
        while not abort_event.is_set():
            if stop_event is not None and stop_event.is_set():
                _trigger_abort(RuntimeError("Canceled by user"))
                break
            ok, item = _get_bounded(out_queue, abort_event, stop_event)
            if not ok:
                if stop_event is not None and stop_event.is_set():
                    _trigger_abort(RuntimeError("Canceled by user"))
                break
            if item is _SENTINEL:
                break
            encode_frame(item)  # type: ignore[arg-type]
            processed += 1
            if on_frame_done is not None:
                on_frame_done(processed)
    except BaseException as exc:
        _trigger_abort(exc)
    finally:
        if abort_event.is_set():
            t_decode.join(timeout=2.0)
            t_infer.join(timeout=2.0)
        else:
            t_decode.join()
            t_infer.join()

    if first_error:
        raise first_error[0]
    if stop_event is not None and stop_event.is_set():
        raise RuntimeError("Canceled by user")
    return processed
