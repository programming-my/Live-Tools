from __future__ import annotations

import os
import re
import tempfile
from datetime import datetime
from typing import Callable, Optional

from .compose import export_chroma_key_overlay, probe_video
from .protocol import fetch_full_history, fetch_history_for_all_title_matches
from .render import render_frames
from .timeline import build_timeline

DEFAULT_FPS = 1
DEFAULT_WORKERS = 10

# Progress budget across the pipeline's stages - rendering and compositing
# both scale with video duration and dominate the runtime for long events,
# so they get the bulk of the range. Fetch/timeline are comparatively quick
# and have no fine-grained progress of their own, so they just jump ahead.
FETCH_DONE_PCT = 5
TIMELINE_DONE_PCT = 10
RENDER_DONE_PCT = 70
COMPOSITE_DONE_PCT = 100

# Extra seconds rendered before the listing's own pinned_offset and after its
# unpinned_offset, so the card's pin/unpin transition isn't cut off at frame
# zero or the very last frame.
ITEM_CLIP_PADDING_SECONDS = 2.0

RENDER_PROGRESS_PATTERN = re.compile(r"Rendered (\d+)/(\d+) frames\.$")
EXPORT_PROGRESS_PATTERN = re.compile(r"Export progress: ([\d.]+)%")


def _clip_bounds_for_segment(
    segment: dict, real_duration_seconds: float, video_duration_seconds: float,
    time_offset: float, time_scale: float, log: Callable[[str], None],
) -> Optional[tuple]:
    """Converts segment's [pinned_offset, unpinned_offset) - in
    real-event-seconds, like everything in the timeline - into the (start,
    end) *video*-second range render_frames actually needs, inverting the
    same time_offset/time_scale mapping render_frames itself applies the
    other way (real = offset + video*scale). For the standalone pipeline
    (time_offset=0, time_scale=1) this is a no-op passthrough. Takes the
    segment directly rather than looking one up by listing_id - several
    matched segments can share one listing_id (a literal re-pin) or have
    different listing_ids with similar titles (a fresh relisting), so the
    caller already has the exact occurrence in hand (see
    find_all_complete_segments_by_title) rather than needing to pick one.
    Returns None (after logging why) if nothing usable was found."""
    unpinned = segment.get("unpinned_offset")
    real_end = unpinned if unpinned is not None else real_duration_seconds
    real_start = max(0.0, segment["pinned_offset"] - ITEM_CLIP_PADDING_SECONDS)
    real_end = min(real_duration_seconds, real_end + ITEM_CLIP_PADDING_SECONDS)

    video_start = max(0.0, (real_start - time_offset) / time_scale)
    video_end = min(video_duration_seconds, (real_end - time_offset) / time_scale)
    if video_end <= video_start:
        log(f"\"{segment['title']}\"'s matched segment doesn't land inside the available video - nothing to export.")
        return None

    log(f"Exporting \"{segment['title']}\": {video_start:.1f}s..{video_end:.1f}s ({video_end - video_start:.1f}s) of the source.")
    return video_start, video_end


def _build_export_jobs(
    matched_segments: Optional[list], real_duration: float, video_duration: float,
    time_offset: float, time_scale: float, log: Callable[[str], None],
) -> list:
    """Builds the (label, bounds) jobs to render - one per matched segment
    (bounds computed via _clip_bounds_for_segment, or None if that
    occurrence doesn't land inside the available video - reported as a
    failed export rather than silently dropped), or a single "full event"
    job spanning the whole video when matched_segments is None (title left
    blank, unchanged from before multi-match support existed)."""
    if matched_segments is None:
        log(f"Exporting the full event overlay: 0.0s..{video_duration:.1f}s ({video_duration:.1f}s).")
        return [("full event", (0.0, video_duration))]
    return [
        (segment["title"], _clip_bounds_for_segment(segment, real_duration, video_duration, time_offset, time_scale, log))
        for segment in matched_segments
    ]


def _match_output_path(output_path: str, index: int) -> str:
    """The first match (index 0) keeps output_path exactly as given -
    unchanged naming for the common single-occurrence/full-event case.
    Later occurrences get _2, _3, ... inserted before the extension."""
    if index == 0:
        return output_path
    stem, ext = os.path.splitext(output_path)
    return f"{stem}_{index + 1}{ext}"


def _fetch_history_and_build_timeline(
    event_url: str, title_query: Optional[str],
    on_log: Callable[[str], None], on_progress: Callable[[float], None],
    should_stop: Optional[Callable[[], bool]] = None,
) -> Optional[tuple]:
    """If title_query is given, searches for every occurrence matching it
    (see protocol.fetch_history_for_all_title_matches - must scan the
    whole event's pin/listing history, since a later occurrence could be
    the very last thing pinned, but still narrows the subsequent
    auction/bid fetch to each matched segment's own range rather than the
    whole event's). Otherwise fetches the event's complete history
    (protocol.fetch_full_history) for a full-event export. Returns
    (history, timeline, matched_segments) - matched_segments is None for a
    full-event export (the sentinel meaning "render the whole event, not
    specific segments") - or None if a title was given but nothing matched
    anywhere in the event."""
    if title_query:
        history = fetch_history_for_all_title_matches(
            event_url, title_query, on_log=on_log, should_stop=should_stop,
            on_progress=lambda frac: on_progress(frac * FETCH_DONE_PCT),
        )
        on_progress(FETCH_DONE_PCT)
        if history is None:
            return None
        matched_segments = history["matched_segments"]
    else:
        history = fetch_full_history(
            event_url, on_log=on_log, should_stop=should_stop,
            on_progress=lambda frac: on_progress(frac * FETCH_DONE_PCT),
        )
        on_progress(FETCH_DONE_PCT)
        matched_segments = None

    on_log("Reconstructing timeline...")
    timeline = build_timeline(history, on_log=on_log)
    return history, timeline, matched_segments


def _fetch_and_calibrate(
    event_url: str, title_query: Optional[str], source_video_path: str, log: Callable[[str], None], progress: Callable[[float], None],
    should_stop: Optional[Callable[[], bool]] = None,
):
    """
    Shared first half of both pipelines: fetch either every matching
    listing's segments or the whole event's history (see
    _fetch_history_and_build_timeline), probe the source video, and
    compute the time_offset/time_scale mapping from video-seconds to
    real-event-seconds. Returns (timeline, matched_segments, video_info,
    time_offset, time_scale), or None if a title was given but not found,
    or the video's duration couldn't be determined (nothing usable to
    render against).
    """
    found = _fetch_history_and_build_timeline(event_url, title_query, log, progress, should_stop)
    if found is None:
        return None
    history, timeline, matched_segments = found
    progress(TIMELINE_DONE_PCT)

    video_info = probe_video(source_video_path)
    duration = video_info["duration_seconds"]
    if not duration:
        log("Could not determine video duration - aborting.")
        return None
    log(f"Source video: {video_info['width']}x{video_info['height']} @ {video_info['fps']}fps, {duration:.0f}s")

    # The downloaded replay's duration rarely matches the real event window
    # (start_time..end_time) exactly - dropped/missing HLS segments are common
    # over a multi-hour recording - so video-second N isn't real-event-second N.
    # Rescale so the timeline lookup tracks the video's actual pace instead of
    # drifting further behind (or ahead) the longer the video runs. This does
    # NOT account for the replay recording simply starting some seconds after
    # the event's official start_time (a fixed lag, not a proportional drift) -
    # nothing in the metadata reveals that gap, so this scale-only estimate
    # can still leave a residual constant-ish lag.
    time_offset = 0.0
    time_scale = 1.0
    if history.get("end_time"):
        event_start = datetime.fromisoformat(history["start_time"].replace("Z", "+00:00"))
        event_end = datetime.fromisoformat(history["end_time"].replace("Z", "+00:00"))
        real_duration = (event_end - event_start).total_seconds()
        if real_duration > 0:
            time_scale = real_duration / duration
            log(f"Real event window: {real_duration:.0f}s vs video: {duration:.0f}s -> time_scale={time_scale:.4f}")

    return timeline, matched_segments, video_info, time_offset, time_scale


# What fraction of one job's own progress slice (see _render_and_export_chroma_key's
# progress_start_pct/progress_end_pct) the render phase takes up, vs. the
# export/compose phase - derived from the original single-job percentage
# budget (RENDER_DONE_PCT - TIMELINE_DONE_PCT) out of (COMPOSITE_DONE_PCT -
# TIMELINE_DONE_PCT) above, so a single-job export still reports progress
# identically to before multi-match support existed.
_RENDER_PHASE_FRACTION = (RENDER_DONE_PCT - TIMELINE_DONE_PCT) / (COMPOSITE_DONE_PCT - TIMELINE_DONE_PCT)


def _render_and_export_chroma_key(
    timeline, start_offset: float, end_offset: float, width: int, height: int, output_path: str,
    fps: int, workers: int, time_offset: float, time_scale: float,
    log: Callable[[str], None], progress: Callable[[float], None],
    progress_start_pct: float, progress_end_pct: float,
) -> bool:
    """Shared render+export tail for build_chroma_key_overlay_video and
    build_standalone_chroma_key_overlay_video - the only difference between
    them is how (timeline, start_offset/end_offset, width, height,
    time_offset, time_scale) get computed upstream (calibrated against a
    source video, or derived directly from the event's own real start/end
    time). [start_offset, end_offset) are in *video* seconds - just one
    matched occurrence's own clip, not the whole event (see
    _clip_bounds_for_segment). progress_start_pct/progress_end_pct is this
    one job's own slice of the overall 0-100 progress bar - with several
    matched occurrences being rendered in turn, each gets an equal slice of
    the range above TIMELINE_DONE_PCT (see build_chroma_key_overlay_video);
    with just one (the common case), the slice is the full
    [TIMELINE_DONE_PCT, COMPOSITE_DONE_PCT] range, same as before multi-match
    support existed."""
    progress_span = progress_end_pct - progress_start_pct
    render_done_pct = progress_start_pct + progress_span * _RENDER_PHASE_FRACTION

    def log_and_track_render(msg: str) -> None:
        log(msg)
        match = RENDER_PROGRESS_PATTERN.search(msg)
        if match:
            done, total = int(match.group(1)), int(match.group(2))
            frac = done / total if total else 0
            progress(progress_start_pct + frac * (render_done_pct - progress_start_pct))

    def log_and_track_export(msg: str) -> None:
        log(msg)
        match = EXPORT_PROGRESS_PATTERN.search(msg)
        if match:
            frac = float(match.group(1)) / 100
            progress(render_done_pct + frac * (progress_end_pct - render_done_pct))

    with tempfile.TemporaryDirectory(prefix="overlay_frames_") as frames_dir:
        log(f"Rendering overlay frames to {frames_dir} (fps={fps}, workers={workers})...")
        render_frames(
            timeline, start_offset, end_offset, fps, frames_dir,
            video_width=width, video_height=height,
            on_log=log_and_track_render, workers=workers, time_scale=time_scale, time_offset=time_offset,
        )
        progress(render_done_pct)

        log("Exporting standalone chroma-key overlay video...")
        success = export_chroma_key_overlay(frames_dir, fps, end_offset - start_offset, output_path, on_log=log_and_track_export)

    if success:
        progress(progress_end_pct)
        log(f"Done! Output saved to {output_path}")
    return success


def build_chroma_key_overlay_video(
    event_url: str,
    source_video_path: str,
    output_path: str,
    title_query: Optional[str] = None,
    on_log: Optional[Callable[[str], None]] = None,
    on_progress: Optional[Callable[[float], None]] = None,
    on_matches_found: Optional[Callable[[list], None]] = None,
    on_export_done: Optional[Callable[[int, bool, str], None]] = None,
    fps: int = DEFAULT_FPS,
    workers: int = DEFAULT_WORKERS,
    should_stop: Optional[Callable[[], bool]] = None,
) -> list:
    """
    Exports an auction overlay as its own standalone chroma-key video (see
    compose.export_chroma_key_overlay), calibrated against a downloaded
    replay's actual duration/resolution - for use as a separate layer in
    external editing software via chroma keying. If title_query is given,
    exports every occurrence matching it (a case-insensitive substring
    match against its pinned listing title) as its own output file - an
    item run more than once during the live (re-pinned, or relisted after
    not selling) produces more than one. on_matches_found, if given, is
    called once with the list of match labels as soon as they're known
    (before any rendering starts, so a results UI can show every expected
    row right away); on_export_done, if given, is called once per match as
    it finishes. With no title_query, exports the whole event as a single
    file. source_video_path is only read (probed for duration/resolution/
    calibration), never modified or re-encoded.

    Returns a list of (output_path, success) - one entry per match (or a
    single entry for a full-event export). The first entry's path is
    always exactly output_path (unchanged naming for the common single-
    occurrence case); later ones have _2, _3, ... inserted before the
    extension (see _match_output_path). Empty if nothing could be fetched
    at all (title not found, or the source video's duration couldn't be
    determined).
    """
    log = on_log or (lambda msg: None)
    progress = on_progress or (lambda pct: None)

    progress(0)
    calibrated = _fetch_and_calibrate(event_url, title_query, source_video_path, log, progress, should_stop)
    if calibrated is None:
        return []
    if should_stop is not None and should_stop():
        log("Stopped by user.")
        return []
    timeline, matched_segments, video_info, time_offset, time_scale = calibrated
    duration = video_info["duration_seconds"]
    real_duration = time_offset + duration * time_scale

    jobs = _build_export_jobs(matched_segments, real_duration, duration, time_offset, time_scale, log)
    if on_matches_found is not None:
        on_matches_found([label for label, _bounds in jobs])

    results = []
    num_jobs = len(jobs)
    for index, (_label, bounds) in enumerate(jobs):
        job_output_path = _match_output_path(output_path, index)
        if should_stop is not None and should_stop():
            log("Stopped by user.")
            break
        if bounds is None:
            results.append((job_output_path, False))
            if on_export_done is not None:
                on_export_done(index, False, job_output_path)
            continue
        start_offset, end_offset = bounds
        slice_start = TIMELINE_DONE_PCT + index * (COMPOSITE_DONE_PCT - TIMELINE_DONE_PCT) / num_jobs
        slice_end = TIMELINE_DONE_PCT + (index + 1) * (COMPOSITE_DONE_PCT - TIMELINE_DONE_PCT) / num_jobs
        success = _render_and_export_chroma_key(
            timeline, start_offset, end_offset, video_info["width"], video_info["height"], job_output_path,
            fps, workers, time_offset, time_scale, log, progress, slice_start, slice_end,
        )
        results.append((job_output_path, success))
        if on_export_done is not None:
            on_export_done(index, success, job_output_path)

    return results


DEFAULT_STANDALONE_WIDTH = 720
DEFAULT_STANDALONE_HEIGHT = 1280


def build_standalone_chroma_key_overlay_video(
    event_url: str,
    output_path: str,
    title_query: Optional[str] = None,
    on_log: Optional[Callable[[str], None]] = None,
    on_progress: Optional[Callable[[float], None]] = None,
    on_matches_found: Optional[Callable[[list], None]] = None,
    on_export_done: Optional[Callable[[int, bool, str], None]] = None,
    fps: int = DEFAULT_FPS,
    workers: int = DEFAULT_WORKERS,
    width: int = DEFAULT_STANDALONE_WIDTH,
    height: int = DEFAULT_STANDALONE_HEIGHT,
    should_stop: Optional[Callable[[], bool]] = None,
) -> list:
    """
    Same idea as build_chroma_key_overlay_video (see its docstring for the
    on_matches_found/on_export_done callbacks and the returned list of
    (output_path, success) - one per matched occurrence), but for when
    there's no downloaded replay to calibrate against - renders directly
    against the event's own real start/end time (time_offset=0,
    time_scale=1.0, so video-second N is real-event-second N exactly) at a
    fixed resolution instead of probing a source video for one. Requires
    the event to have already ended (a known end_time) since there's no
    video to derive a duration from otherwise.
    """
    log = on_log or (lambda msg: None)
    progress = on_progress or (lambda pct: None)

    progress(0)
    found = _fetch_history_and_build_timeline(event_url, title_query, log, progress, should_stop)
    if found is None:
        return []
    history, timeline, matched_segments = found
    if should_stop is not None and should_stop():
        log("Stopped by user.")
        return []
    progress(TIMELINE_DONE_PCT)

    if not history.get("end_time"):
        log("This event hasn't ended yet (no end time) - can't determine how long to render for.")
        return []

    event_start = datetime.fromisoformat(history["start_time"].replace("Z", "+00:00"))
    event_end = datetime.fromisoformat(history["end_time"].replace("Z", "+00:00"))
    duration = (event_end - event_start).total_seconds()
    if duration <= 0:
        log("Could not determine a valid event duration - aborting.")
        return []
    log(f"Event duration: {duration:.0f}s - no source video, rendering at {width}x{height}.")

    jobs = _build_export_jobs(matched_segments, duration, duration, 0.0, 1.0, log)
    if on_matches_found is not None:
        on_matches_found([label for label, _bounds in jobs])

    results = []
    num_jobs = len(jobs)
    for index, (_label, bounds) in enumerate(jobs):
        job_output_path = _match_output_path(output_path, index)
        if should_stop is not None and should_stop():
            log("Stopped by user.")
            break
        if bounds is None:
            results.append((job_output_path, False))
            if on_export_done is not None:
                on_export_done(index, False, job_output_path)
            continue
        start_offset, end_offset = bounds
        slice_start = TIMELINE_DONE_PCT + index * (COMPOSITE_DONE_PCT - TIMELINE_DONE_PCT) / num_jobs
        slice_end = TIMELINE_DONE_PCT + (index + 1) * (COMPOSITE_DONE_PCT - TIMELINE_DONE_PCT) / num_jobs
        success = _render_and_export_chroma_key(
            timeline, start_offset, end_offset, width, height, job_output_path,
            fps, workers, 0.0, 1.0, log, progress, slice_start, slice_end,
        )
        results.append((job_output_path, success))
        if on_export_done is not None:
            on_export_done(index, success, job_output_path)

    return results
