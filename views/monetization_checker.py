"""Public YouTube monetization checker page."""

from __future__ import annotations

from datetime import datetime, timezone

from fasthtml.common import A, Button, Div, Form, H1, H2, Img, Input, Label, P, Progress, Span
from monsterui.all import UkIcon

from components.creator_search import CreatorSearchField, MONETIZATION_CREATOR_SEARCH_TARGET
from services.monetization_checker import CreatorSignals, StudioMetrics, YPPTargetComparison


def _number(value: int | None) -> str:
    return f"{value:,}" if value is not None else "Not available"


def _progress(label: str, current: int | None, target: int, suffix: str = "") -> Div:
    progress = (
        Progress(max=target, aria_label=label, cls="w-full accent-red-600 mt-2")
        if current is None
        else Progress(
            value=min(current, target),
            max=target,
            aria_label=label,
            cls="w-full accent-red-600 mt-2",
        )
    )
    return Div(
        Div(
            Span(label, cls="text-sm font-semibold"),
            Span(f"{_number(current)} / {target:,}{suffix}", cls="text-sm text-muted-foreground"),
            cls="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1",
        ),
        progress,
        cls="space-y-1",
    )


def monetization_checker_form(value: str = "", error: str = "") -> Div:
    error_node = P(error, cls="text-sm text-red-700 mt-3", role="alert") if error else ""
    return Div(
        Form(
            Label("YouTube channel", for_="channel", cls="block text-sm font-semibold mb-2"),
            Div(
                CreatorSearchField(
                    input_id="channel",
                    input_name="channel",
                    suggestion_id=MONETIZATION_CREATOR_SEARCH_TARGET,
                    value=value,
                    placeholder="Search by channel name, @handle, URL, or UC ID",
                    aria_label="Search YouTube channels by name or identifier",
                    root_cls="relative min-w-0 flex-1",
                    input_cls="w-full rounded-lg border border-border bg-background pl-10 pr-4 py-3 text-base",
                    required=True,
                ),
                Button(
                    "Check public signals",
                    type="submit",
                    cls="shrink-0 rounded-lg bg-red-600 px-5 py-3 font-semibold text-white hover:bg-red-700",
                ),
                cls="flex flex-col sm:flex-row gap-3",
            ),
            error_node,
            method="post",
            action="/tools/youtube-monetization-checker",
            cls="mt-6",
        ),
        cls="rounded-lg border border-border bg-card p-5 sm:p-7",
    )


def _studio_metrics_form(channel: str, metrics: StudioMetrics) -> Div:
    return Form(
        Input(type="hidden", name="channel", value=channel),
        Div(
            Div(
                Label(
                    "Qualified public watch hours (last 365 days)",
                    fr="watch_hours",
                    cls="block text-sm font-semibold mb-2",
                ),
                Input(
                    id="watch_hours",
                    name="watch_hours",
                    type="number",
                    min="0",
                    max="100000000",
                    step="1",
                    value=(
                        ""
                        if metrics.qualified_watch_hours_365d is None
                        else metrics.qualified_watch_hours_365d
                    ),
                    placeholder="From YouTube Studio",
                    cls="w-full rounded-lg border border-border bg-background px-3 py-2",
                ),
            ),
            Div(
                Label(
                    "Qualified Shorts views (last 90 days)",
                    fr="shorts_views",
                    cls="block text-sm font-semibold mb-2",
                ),
                Input(
                    id="shorts_views",
                    name="shorts_views",
                    type="number",
                    min="0",
                    max="1000000000",
                    step="1",
                    value=(
                        ""
                        if metrics.qualified_shorts_views_90d is None
                        else metrics.qualified_shorts_views_90d
                    ),
                    placeholder="From YouTube Studio",
                    cls="w-full rounded-lg border border-border bg-background px-3 py-2",
                ),
            ),
            cls="grid grid-cols-1 sm:grid-cols-2 gap-4",
        ),
        Button(
            "Compare Studio metrics",
            type="submit",
            cls="rounded-lg border border-border px-4 py-2 font-semibold hover:bg-muted mt-4",
        ),
        P(
            "These values are used only for this comparison and are not saved to your account.",
            cls="text-xs text-muted-foreground mt-3",
        ),
        method="post",
        action="/tools/youtube-monetization-checker",
        cls="mt-4",
    )


def _comparison_text(
    value: bool | None, subscribers_available: bool, metrics: StudioMetrics
) -> str:
    if value is None:
        if not subscribers_available:
            return "Subscriber count hidden; comparison unavailable"
        if metrics.qualified_watch_hours_365d is None or metrics.qualified_shorts_views_90d is None:
            return "Add the missing Studio metric to compare both qualification paths"
        return "Comparison unavailable"
    return "Entered numeric thresholds met" if value else "One or more numeric thresholds not met"


def _comparison_status(
    value: bool | None, subscribers_available: bool, metrics: StudioMetrics
) -> Div:
    if value is True:
        icon, colour = "check", "text-emerald-700 dark:text-emerald-300"
    elif value is False:
        icon, colour = "close", "text-red-700 dark:text-red-300"
    else:
        icon, colour = "info", "text-muted-foreground"
    return Div(
        UkIcon(icon, cls=f"size-4 shrink-0 {colour}", aria_hidden="true"),
        Span(
            _comparison_text(value, subscribers_available, metrics),
            cls=f"text-sm font-semibold {colour}",
        ),
        cls="flex items-start gap-2 mt-3",
        role="status",
    )


def monetization_result(
    result: CreatorSignals,
    channel: str,
    metrics: StudioMetrics,
    comparison: YPPTargetComparison,
) -> Div:
    return Div(
        Div(
            Div(
                (
                    Img(
                        src=result.thumbnail_url,
                        alt="",
                        cls="size-14 rounded-full border border-border object-cover",
                        loading="lazy",
                    )
                    if result.thumbnail_url
                    else ""
                ),
                Div(
                    H2(result.title, cls="text-xl font-bold"),
                    P(f"Channel ID: {result.channel_id}", cls="text-xs text-muted-foreground mt-1"),
                ),
                cls="flex items-center gap-4 min-w-0",
            ),
            P("Public signals", cls="text-sm font-semibold text-emerald-800"),
            cls="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-4",
        ),
        P(
            "This is a comparison of public counts and any Studio values you enter, not a YPP eligibility decision or confirmation of active monetization.",
            cls="text-sm text-muted-foreground mt-3",
        ),
        Div(
            Div(
                H2("Public channel data", cls="text-lg font-semibold"),
                P(
                    ("Cached public signals · as of " if result.is_cached else "Fetched ")
                    + result.fetched_at[:10]
                    + (" · stale snapshot" if result.cache_stale else ""),
                    cls="text-xs text-muted-foreground mt-1",
                ),
                Div(
                    _progress("Subscribers", result.subscribers, 1000),
                    _progress("Public uploads in last 90 days", result.recent_upload_count, 3, "+"),
                    cls="space-y-5 mt-5",
                ),
                P(
                    f"{_number(result.lifetime_view_count)} lifetime public views · {_number(result.video_count)} total public videos · Country field: {result.country or 'not supplied'} (not used as account/YPP region)",
                    cls="text-sm text-muted-foreground mt-5",
                ),
            ),
            Div(
                H2("Qualified metrics from Studio", cls="text-lg font-semibold"),
                P(
                    "YouTube does not expose these qualified rolling totals through public channel data.",
                    cls="text-sm text-muted-foreground mt-1",
                ),
                _studio_metrics_form(channel, metrics),
                Div(
                    _progress(
                        "Qualified watch hours · current full-tier target",
                        metrics.qualified_watch_hours_365d,
                        4000,
                    ),
                    _progress(
                        "Qualified Shorts views · current full-tier target",
                        metrics.qualified_shorts_views_90d,
                        10_000_000,
                    ),
                    cls="space-y-5 mt-5",
                ),
            ),
            cls="grid grid-cols-1 lg:grid-cols-2 gap-6 border-y border-border py-6 mt-5",
        ),
        Div(
            H2("Threshold comparison", cls="text-lg font-semibold"),
            P(
                "Rules shown for reference. Numeric counts do not account for policy, region, account, or application requirements.",
                cls="text-sm text-muted-foreground mt-1",
            ),
            Div(
                Div(
                    H2("Expanded YPP", cls="text-base font-semibold"),
                    P(
                        "500 subscribers + 3 public uploads in 90 days, and 3,000 qualified public watch hours in 365 days OR 3 million qualified Shorts views in 90 days.",
                        cls="text-sm mt-2",
                    ),
                    _comparison_status(
                        comparison.expanded_ypp, result.subscribers is not None, metrics
                    ),
                    P(
                        "The public upload count is a signal only; this checker cannot verify YouTube's valid-upload criteria.",
                        cls="text-xs text-muted-foreground mt-2",
                    ),
                    cls="border-l-2 border-emerald-600 pl-4",
                ),
                Div(
                    H2("Full YPP · through Jan 31, 2027", cls="text-base font-semibold"),
                    P(
                        "1,000 subscribers + 4,000 qualified public watch hours in 365 days OR 10 million qualified Shorts views in 90 days.",
                        cls="text-sm mt-2",
                    ),
                    _comparison_status(
                        comparison.full_ypp_current, result.subscribers is not None, metrics
                    ),
                    cls="border-l-2 border-red-600 pl-4",
                ),
                Div(
                    H2("Full YPP · new applicants from Feb 1, 2027", cls="text-base font-semibold"),
                    P(
                        "1,000 subscribers + 8,000 qualified public watch hours in 365 days OR 20 million qualified Shorts views in 90 days. Existing YPP members are unaffected.",
                        cls="text-sm mt-2",
                    ),
                    _comparison_status(
                        comparison.full_ypp_2027, result.subscribers is not None, metrics
                    ),
                    cls="border-l-2 border-amber-600 pl-4",
                ),
                cls="grid grid-cols-1 lg:grid-cols-3 gap-6 mt-5",
            ),
            cls="py-6 border-b border-border",
        ),
        Div(
            H2("Account and policy checks", cls="text-lg font-semibold"),
            P(
                "Not assessed from public channel data",
                cls="text-sm font-semibold text-amber-800 mt-2",
            ),
            P(
                "Eligible country or region · channel policy compliance and active strikes · 2-Step Verification · Advanced Features · AdSense for YouTube · application and current YPP status",
                cls="text-sm text-muted-foreground mt-2",
            ),
            A(
                "Review YouTube's current YPP requirements",
                href="https://support.google.com/youtube/answer/72851",
                target="_blank",
                rel="noopener noreferrer",
                cls="inline-block text-sm font-semibold text-primary underline underline-offset-2 mt-3",
            ),
            cls="py-6",
        ),
        cls="mt-6",
    )


def _elapsed(created_at: str | None) -> str:
    if not created_at:
        return "Elapsed time is not available yet."
    try:
        created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        if created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        seconds = max(0, int((datetime.now(timezone.utc) - created).total_seconds()))
    except (TypeError, ValueError):
        return "Elapsed time is not available yet."
    if seconds < 60:
        return f"Waiting for {seconds} seconds."
    return f"Waiting for {seconds // 60} min {seconds % 60:02d} sec."


def monetization_pending(
    channel: str,
    *,
    created_at: str | None = None,
    started: bool = False,
    metrics: StudioMetrics = StudioMetrics(),
) -> Div:
    return Form(
        Input(type="hidden", name="channel", value=channel),
        Input(
            type="hidden",
            name="watch_hours",
            value=(
                ""
                if metrics.qualified_watch_hours_365d is None
                else metrics.qualified_watch_hours_365d
            ),
        ),
        Input(
            type="hidden",
            name="shorts_views",
            value=(
                ""
                if metrics.qualified_shorts_views_90d is None
                else metrics.qualified_shorts_views_90d
            ),
        ),
        Div(
            H2(
                "Checking public channel data" if started else "Request queued",
                cls="text-lg font-semibold",
            ),
            P(
                (
                    "The creator worker is syncing the public channel signals."
                    if started
                    else "The creator worker will resolve the channel and sync its public signals."
                ),
                cls="text-sm text-muted-foreground mt-2",
            ),
            Progress(max=100, aria_hidden="true", cls="w-full accent-red-600 mt-4"),
            P(_elapsed(created_at), cls="text-sm font-medium mt-3", aria_live="polite"),
            P(
                "A reliable typical completion time is not available yet.",
                cls="text-xs text-muted-foreground mt-1",
            ),
            P(
                (
                    "Your entered Studio metrics will be compared when public data is ready."
                    if metrics.qualified_watch_hours_365d is not None
                    or metrics.qualified_shorts_views_90d is not None
                    else ""
                ),
                cls="text-xs text-muted-foreground mt-2",
            ),
            cls="border-y border-border py-5 mt-5",
            role="status",
        ),
        method="post",
        action="/tools/youtube-monetization-checker/status",
        hx_post="/tools/youtube-monetization-checker/status",
        hx_trigger="every 4s",
        hx_target="this",
        hx_swap="outerHTML",
    )


def monetization_failed() -> Div:
    return Div(
        H2("Could not retrieve public channel data", cls="text-lg font-semibold"),
        P(
            "The worker could not complete this check. Verify the channel URL and try again.",
            cls="text-sm text-muted-foreground mt-2",
        ),
        cls="border-l-2 border-red-600 py-3 pl-4 mt-5",
        role="alert",
    )


def monetization_checker_page(
    input_value: str = "",
    error: str = "",
    result: CreatorSignals | None = None,
    pending: bool = False,
    metrics: StudioMetrics = StudioMetrics(),
    comparison: YPPTargetComparison | None = None,
    pending_node: Div | None = None,
) -> Div:
    return Div(
        Div(
            Span(
                "FREE CREATOR TOOL",
                cls="text-xs font-semibold uppercase tracking-[0.18em] text-primary",
            ),
            H1(
                "YouTube Monetization Checker",
                cls="text-4xl sm:text-5xl font-bold tracking-tight mt-3",
            ),
            P(
                "Review public channel signals against YouTube Partner Program thresholds, with qualified metrics from your Studio dashboard.",
                cls="text-lg text-muted-foreground max-w-3xl mt-4",
            ),
            cls="py-10 sm:py-14",
        ),
        monetization_checker_form(input_value, error),
        pending_node if pending_node else (monetization_pending(input_value) if pending else ""),
        (
            monetization_result(
                result, input_value, metrics, comparison or YPPTargetComparison(None, None, None)
            )
            if result
            else ""
        ),
        Div(
            A(
                "YouTube public Channels API documentation",
                href="https://developers.google.com/youtube/v3/docs/channels/list",
                target="_blank",
                rel="noopener noreferrer",
                cls="text-sm font-semibold text-primary underline underline-offset-2",
            ),
            cls="py-5 border-t border-border mt-6 mb-10",
        ),
        cls="max-w-5xl mx-auto px-4",
    )
