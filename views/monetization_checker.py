"""Public YouTube monetization checker page."""

from __future__ import annotations

from fasthtml.common import A, Button, Div, Form, H1, H2, Img, Input, Label, P, Span

from services.monetization_checker import MonetizationResult


def _number(value: int | None) -> str:
    return f"{value:,}" if value is not None else "Unavailable"


def _money(value: float | None) -> str:
    if value is None:
        return "Unavailable"
    if value >= 1_000:
        return f"${value:,.0f}"
    return f"${value:,.2f}"


def monetization_checker_form(value: str = "", error: str = "") -> Div:
    error_node = P(error, cls="text-sm text-red-700 mt-3", role="alert") if error else ""
    return Div(
        Form(
            Label("Channel URL or handle", for_="channel", cls="block text-sm font-semibold mb-2"),
            Div(
                Input(
                    id="channel",
                    name="channel",
                    type="text",
                    value=value,
                    placeholder="@MKBHD, youtube.com/@MKBHD, or a UC channel ID",
                    required=True,
                    cls="w-full rounded-lg border border-border bg-background px-4 py-3 text-base",
                ),
                Button(
                    "Check readiness",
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
        cls="rounded-xl border border-border bg-card p-5 sm:p-7",
    )


def _progress_bar(label: str, current: int | None, target: int) -> Div:
    percentage = (
        0
        if current is None
        else 100 if target <= 0 or current >= target else round(current / target * 100)
    )
    return Div(
        Div(
            Span(label, cls="text-sm font-semibold"),
            Span(
                f"{_number(current)} / {_number(target)}",
                cls="text-sm text-muted-foreground",
            ),
            cls="flex items-center justify-between gap-3",
        ),
        Div(
            Div(cls="h-2 rounded-full bg-red-600", style=f"width: {min(percentage, 100)}%"),
            cls="mt-2 h-2 rounded-full bg-muted overflow-hidden",
        ),
        cls="space-y-1",
    )


def _metric_card(label: str, value: str, detail: str) -> Div:
    return Div(
        P(label, cls="text-xs font-semibold uppercase tracking-wide text-muted-foreground"),
        P(value, cls="text-2xl font-bold text-foreground mt-1"),
        P(detail, cls="text-sm text-muted-foreground mt-1"),
        cls="rounded-lg border border-border bg-background p-4",
    )


def monetization_result(result: MonetizationResult) -> Div:
    status_cls = (
        "border-emerald-300 bg-emerald-50 text-emerald-900"
        if result.status in {"likely_full", "lower_tier_ready"}
        else (
            "border-amber-300 bg-amber-50 text-amber-900"
            if result.status == "approaching"
            else "border-border bg-muted/40 text-foreground"
        )
    )

    watch_text = (
        f"~{result.estimated_watch_hours:,.0f} hours/year"
        if result.estimated_watch_hours is not None
        else "Not available publicly"
    )

    return Div(
        Div(
            Div(
                (
                    Img(
                        src=result.thumbnail_url,
                        alt="",
                        cls="size-16 rounded-full border border-border object-cover",
                        loading="lazy",
                    )
                    if result.thumbnail_url
                    else ""
                ),
                Div(
                    H2(result.title, cls="text-xl font-bold"),
                    P(f"Channel ID: {result.channel_id}", cls="text-xs text-muted-foreground mt-1"),
                    cls="min-w-0",
                ),
                cls="flex items-center gap-4",
            ),
            Span(
                result.status_label,
                cls=f"inline-flex rounded-full border px-3 py-1 text-sm font-semibold {status_cls}",
            ),
            cls="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-4",
        ),
        P(
            "This compares public metrics and a rough watch-time proxy with numeric targets. It cannot determine YPP eligibility or active monetization.",
            cls="mt-4 text-sm text-muted-foreground",
        ),
        Div(
            _metric_card("Subscribers", _number(result.subscribers), "Public YPP threshold: 1,000"),
            _metric_card(
                "Public uploads",
                _number(result.video_count),
                (
                    "3+ uploaded in the last 90 days"
                    if result.recent_upload_count >= 3
                    else f"{result.recent_upload_count} uploaded in the last 90 days"
                ),
            ),
            _metric_card(
                "Lifetime views", _number(result.lifetime_view_count), "Public channel total"
            ),
            _metric_card(
                "Estimated watch-time proxy",
                watch_text,
                "Lifetime views may include Shorts and other non-qualifying views.",
            ),
            cls="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 mt-5",
        ),
        Div(
            Div(
                H2("Public target comparison", cls="text-lg font-semibold"),
                P(
                    "A rough comparison only; qualified watch hours and Shorts views are not public.",
                    cls="text-sm text-muted-foreground mt-1",
                ),
                cls="mb-5",
            ),
            _progress_bar("Subscribers for ad revenue", result.subscribers, 1000),
            Div(
                _progress_bar("Lower-tier uploads", result.recent_upload_count, 3),
                cls="mt-4",
            ),
            cls="rounded-xl border border-border bg-card p-5 mt-5",
        ),
        Div(
            H2("Estimated monthly ad revenue", cls="text-lg font-semibold"),
            Div(
                Div(
                    P("Low", cls="text-xs font-semibold text-muted-foreground"),
                    P(_money(result.earnings_low), cls="text-xl font-bold"),
                ),
                Div(
                    P("Central", cls="text-xs font-semibold text-muted-foreground"),
                    P(_money(result.earnings_mid), cls="text-2xl font-bold text-red-700"),
                ),
                Div(
                    P("High", cls="text-xs font-semibold text-muted-foreground"),
                    P(_money(result.earnings_high), cls="text-xl font-bold"),
                ),
                cls="grid grid-cols-3 gap-3 mt-4",
            ),
            P(
                "Defensible scenario range from ViralVibes' fixed earnings model, not verified earnings.",
                cls="text-sm text-muted-foreground mt-4",
            ),
            A(
                "Read the revenue methodology",
                href="/methodology",
                cls="inline-block text-sm font-semibold text-primary underline underline-offset-2 mt-2",
            ),
            cls="rounded-xl border border-border bg-card p-5 mt-5",
        ),
        cls="mt-6",
    )


def monetization_checker_page(
    input_value: str = "",
    error: str = "",
    result: MonetizationResult | None = None,
    pending: bool = False,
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
                "Check public subscriber, upload, and estimated watch-time signals against YouTube Partner Program thresholds.",
                cls="text-lg text-muted-foreground max-w-3xl mt-4",
            ),
            cls="py-10 sm:py-14",
        ),
        monetization_checker_form(input_value, error),
        (
            Div(
                H2("Your check is queued", cls="text-lg font-semibold"),
                P(
                    "The creator worker is fetching public channel data. Refresh this page in a few minutes to see the estimate.",
                    cls="text-sm text-muted-foreground mt-2",
                ),
                cls="rounded-lg border border-amber-300 bg-amber-50 p-5 mt-5",
                role="status",
            )
            if pending
            else ""
        ),
        monetization_result(result) if result else "",
        Div(
            H2("What this checker can and cannot verify", cls="text-lg font-semibold"),
            P(
                "YouTube's public API exposes subscriber, lifetime view, video, and channel metadata. It does not expose rolling 365-day qualified watch hours, rolling 90-day qualified Shorts views, policy strikes, account features, or AdSense linkage.",
                cls="text-sm text-muted-foreground mt-2",
            ),
            P(
                "The watch-hour figure is derived from lifetime views, which can include non-qualifying views and may overstate progress. Shorts eligibility and active monetization require checking YouTube Studio.",
                cls="text-sm text-muted-foreground mt-2",
            ),
            Div(
                A(
                    "Official YPP eligibility",
                    href="https://support.google.com/youtube/answer/72851",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls="text-sm font-semibold text-primary underline underline-offset-2",
                ),
                Span(" · ", cls="text-muted-foreground"),
                A(
                    "YouTube Channels API",
                    href="https://developers.google.com/youtube/v3/docs/channels/list",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls="text-sm font-semibold text-primary underline underline-offset-2",
                ),
                cls="mt-3",
            ),
            cls="rounded-xl border border-border bg-muted/30 p-5 mt-5 mb-12",
        ),
        cls="max-w-5xl mx-auto px-4",
    )
