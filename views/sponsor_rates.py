"""Static, source-transparent sponsor-rate benchmark page."""

from __future__ import annotations

import math

from fasthtml.common import *

SPONSOR_RATE_ROWS = (
    ("Nano", "Under 10K", 450, 242, 1100, 46),
    ("Micro", "10K–100K", 1500, 750, 2600, 103),
    ("Mid", "100K–500K", 2000, 975, 4375, 66),
    ("Macro", "500K–1M", 5000, 2200, 10000, 17),
    ("Mega", "1M+", 11750, 5250, 26625, 18),
)

SPONSOR_NICHE_ROWS = (
    # p25/p75 are linear inclusive quartiles from the validated asking-only
    # raw cut (510 rows; source_type=gig_listing excluded), rounded to USD.
    ("Design", 2175, 1775, 3397, 10, None, None),
    ("Business", 2000, 950, 5000, 21, "/lists/category/business", None),
    ("Tech", 1500, 500, 3000, 82, "/lists/category/technology", None),
    ("Gaming", 700, 275, 1600, 19, "/lists/category/video-game-culture", None),
    ("Education", 600, 200, 3500, 17, "/lists/category/knowledge", "Knowledge"),
    ("Finance", 540, 200, 1050, 20, None, None),
    ("Home", 500, 225, 600, 11, None, None),
    ("Automotive", 475, 262, 3375, 16, "/lists/category/vehicle", "Vehicle"),
    ("Food", 400, 150, 475, 15, "/lists/category/food", None),
    ("Music", 400, 262, 885, 10, "/lists/category/music", None),
    ("Lifestyle", 350, 238, 1275, 16, "/lists/category/lifestyle-sociology", None),
    ("Beauty", 350, 200, 750, 15, "/lists/category/fashion", "Fashion"),
    ("Travel", 275, 215, 412, 12, "/lists/category/tourism", "Tourism"),
    ("Comedy", 250, 112, 2250, 15, "/lists/category/humour", None),
    ("Fitness", 225, 162, 350, 15, "/lists/category/physical-fitness", None),
    ("Sports", 150, 88, 700, 11, None, None),
)

MARKETPLACE_RATE_ROWS = (
    ("Passionfroot", "https://www.passionfroot.me/creators", 2000, 1000, 4375, 150),
    ("Collabstr", "https://collabstr.com/influencers", 300, 150, 600, 258),
)

SPONSOR_ASKING_RATES = 510
SPONSOR_CREATORS = 357
SPONSOR_CLOSED_CARDS = 6
SPONSOR_KNOWN_SIZE_ROWS = sum(row[5] for row in SPONSOR_RATE_ROWS)
SPONSOR_CAPTURE_MONTH = "November 2026"
SPONSOR_CAPTURE_DATE = "November 27, 2026"
SPONSOR_RECOMPUTED_DATE = "December 17, 2026"
_SOURCE_LINK_CLS = (
    "text-foreground underline decoration-muted-foreground underline-offset-4 "
    "hover:text-red-600 focus-visible:outline focus-visible:outline-2 "
    "focus-visible:outline-offset-2 focus-visible:outline-red-600"
)


def _money(value: int) -> str:
    return f"${value:,}"


def _log_position(value: int, minimum: int, maximum: int) -> float:
    """Map a positive value onto a shared 0–100 logarithmic chart scale."""
    if minimum >= maximum:
        return 50.0
    value = min(max(value, minimum), maximum)
    return math.log(value / minimum) / math.log(maximum / minimum) * 100


def _box_plot(low: int, median: int, high: int, minimum: int, maximum: int, label: str) -> Div:
    left = _log_position(low, minimum, maximum)
    right = _log_position(high, minimum, maximum)
    middle = _log_position(median, minimum, maximum)
    return Div(
        Span(
            cls="absolute inset-y-0 rounded-sm bg-red-600/70",
            style=f"left: {left:.2f}%; width: {max(0, right - left):.2f}%",
            aria_hidden="true",
        ),
        Span(
            cls=(
                "absolute top-1/2 z-10 h-3.5 w-3.5 -translate-x-1/2 -translate-y-1/2 "
                "rounded-full border-2 border-white bg-red-700 shadow-sm"
            ),
            style=f"left: {middle:.2f}%",
            aria_hidden="true",
        ),
        cls="relative h-3 w-full min-w-0 rounded-sm bg-muted",
        role="img",
        aria_label=label,
    )


def _scale_ends(low: int, high: int, desktop_columns: str) -> Div:
    return Div(
        Div(
            Div(
                Div(
                    Span(
                        "Lowest p25",
                        cls="text-xs font-medium text-muted-foreground",
                    ),
                    Strong(
                        _money(low),
                        cls="text-sm font-semibold tabular-nums text-foreground",
                    ),
                    cls="flex min-w-0 flex-col items-start gap-0.5",
                ),
                Div(
                    Span(
                        "Highest p75",
                        cls="text-xs font-medium text-muted-foreground",
                    ),
                    Strong(
                        _money(high),
                        cls="text-sm font-semibold tabular-nums text-foreground",
                    ),
                    cls="flex min-w-0 flex-col items-end gap-0.5",
                ),
                cls="flex items-start justify-between gap-4",
            ),
            Div(
                Span(
                    cls="absolute -top-1 h-2 w-px bg-muted-foreground/60",
                    aria_hidden="true",
                ),
                Span(
                    cls="absolute -top-1 right-0 h-2 w-px bg-muted-foreground/60",
                    aria_hidden="true",
                ),
                cls="relative mx-px mt-2 border-t border-border",
                aria_hidden="true",
            ),
            cls="col-span-full min-w-0 pb-2 md:col-span-1 md:col-start-2",
            role="group",
            aria_label=(
                f"Shared logarithmic scale from the lowest 25th percentile, {_money(low)}, "
                f"to the highest 75th percentile, {_money(high)}"
            ),
        ),
        cls=f"grid grid-cols-1 {desktop_columns}",
    )


def sponsor_rates_content() -> Main:
    tier_scale_min = min(low for _tier, _size, _median, low, _high, _n in SPONSOR_RATE_ROWS)
    tier_scale_max = max(high for _tier, _size, _median, _low, high, _n in SPONSOR_RATE_ROWS)
    tier_rows = [
        Li(
            Div(
                Div(
                    Span(tier, cls="block text-sm font-semibold text-foreground"),
                    Span(size, cls="block text-xs text-muted-foreground"),
                ),
                _box_plot(
                    low,
                    median,
                    high,
                    tier_scale_min,
                    tier_scale_max,
                    f"{tier}: middle 50 percent {_money(low)} to {_money(high)}, "
                    f"median {_money(median)}",
                ),
                Div(
                    Span(
                        f"{_money(median)} median · n={sample_count}",
                        cls="block text-xs font-medium tabular-nums text-foreground sm:text-sm",
                    ),
                    Span(
                        f"Middle 50%: {_money(low)}–{_money(high)}",
                        cls="block text-xs tabular-nums text-muted-foreground",
                    ),
                    cls=(
                        "col-span-full flex flex-wrap items-baseline gap-x-3 gap-y-1 "
                        "md:col-span-1 md:block md:text-right"
                    ),
                ),
                cls=(
                    "grid min-w-0 grid-cols-1 items-center gap-x-4 gap-y-2 "
                    "sm:grid-cols-[8rem_minmax(0,1fr)] "
                    "md:grid-cols-[8rem_minmax(0,1fr)_15rem] md:gap-5"
                ),
            ),
            cls="py-4",
        )
        for tier, size, median, low, high, sample_count in SPONSOR_RATE_ROWS
    ]
    niche_scale_min = min(
        low for _name, _median, low, _high, _n, _href, _alias in SPONSOR_NICHE_ROWS
    )
    niche_scale_max = max(
        high for _name, _median, _low, high, _n, _href, _alias in SPONSOR_NICHE_ROWS
    )
    niche_rows = [
        Li(
            Div(
                Div(
                    (
                        A(
                            f"{name}{f' ({category_alias})' if category_alias else ''}",
                            href=category_href,
                            cls=(
                                "text-sm font-medium text-foreground underline decoration-muted-foreground "
                                "underline-offset-4 hover:text-red-600 break-words"
                            ),
                        )
                        if category_href
                        else Span(
                            name,
                            cls="text-sm font-medium text-foreground",
                        )
                    ),
                ),
                _box_plot(
                    low,
                    median,
                    high,
                    niche_scale_min,
                    niche_scale_max,
                    f"{name}: middle 50 percent {_money(low)} to {_money(high)}, "
                    f"median {_money(median)}",
                ),
                Div(
                    Span(
                        f"{_money(median)} asking median",
                        cls="font-medium text-foreground",
                    ),
                    Span(
                        f"n={sample_count} · middle 50% {_money(low)}–{_money(high)}",
                        cls="text-muted-foreground",
                    ),
                    cls=(
                        "col-span-full flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5 "
                        "text-xs leading-relaxed tabular-nums sm:text-sm md:col-span-1 md:justify-end "
                        "md:text-right"
                    ),
                ),
                cls=(
                    "grid min-w-0 grid-cols-1 items-center gap-x-3 gap-y-2 "
                    "sm:grid-cols-[minmax(8rem,auto)_minmax(0,1fr)] "
                    "md:grid-cols-[12rem_minmax(0,1fr)_auto] md:gap-3"
                ),
            ),
            cls="py-3",
        )
        for (
            name,
            median,
            low,
            high,
            sample_count,
            category_href,
            category_alias,
        ) in SPONSOR_NICHE_ROWS
    ]
    marketplace_rows = [
        Tr(
            Th(
                A(
                    source,
                    href=url,
                    target="_blank",
                    rel="noopener noreferrer",
                    cls=_SOURCE_LINK_CLS,
                ),
                scope="row",
                cls="px-2 py-3 text-left font-semibold sm:px-4",
            ),
            Td(_money(median), cls="px-2 py-3 text-right tabular-nums sm:px-4"),
            Td(
                f"{_money(low)}–{_money(high)}",
                cls="px-2 py-3 text-right tabular-nums sm:px-4",
            ),
            Td(str(sample_count), cls="px-2 py-3 text-right tabular-nums sm:px-4"),
            cls="border-t border-border",
        )
        for source, url, median, low, high, sample_count in MARKETPLACE_RATE_ROWS
    ]

    return Main(
        Div(
            Section(
                P(
                    f"VIRALVIBES BENCHMARK · LAST UPDATED {SPONSOR_RECOMPUTED_DATE.upper()}",
                    cls="text-xs font-semibold tracking-widest text-red-600 mb-4",
                ),
                H1(
                    "What YouTube creators ask for sponsorships",
                    cls="max-w-3xl text-3xl sm:text-4xl font-bold leading-tight text-foreground mb-4",
                ),
                P(
                    f"{SPONSOR_ASKING_RATES} published asking rates from {SPONSOR_CREATORS} "
                    f"creators, captured {SPONSOR_CAPTURE_MONTH}. Asking rates are not closed prices; "
                    f"only {SPONSOR_CLOSED_CARDS} closed deals are in the set.",
                    cls="max-w-2xl text-base sm:text-lg leading-relaxed text-muted-foreground mb-7",
                ),
                Div(
                    A(
                        "Ask about the benchmark",
                        href="/contact",
                        cls=(
                            "inline-flex min-h-11 items-center justify-center rounded-md bg-red-600 "
                            "px-5 py-3 text-sm font-semibold text-white hover:bg-red-700 "
                            "focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 "
                            "focus-visible:outline-red-600"
                        ),
                    ),
                    A(
                        "Explore niche rates",
                        href="#niche-rates",
                        cls=(
                            "inline-flex min-h-11 items-center justify-center rounded-md border "
                            "border-border px-5 py-3 text-sm font-semibold text-foreground "
                            "hover:bg-muted focus-visible:outline focus-visible:outline-2 "
                            "focus-visible:outline-offset-2"
                        ),
                    ),
                    cls="flex flex-col gap-3 sm:flex-row sm:flex-wrap",
                ),
                cls="py-10 sm:py-14",
            ),
            Section(
                Div(
                    *[
                        Div(
                            Strong(
                                f"{value:,}" if isinstance(value, int) else value,
                                cls="block text-2xl font-bold tabular-nums text-foreground",
                            ),
                            Span(label, cls="mt-1 block text-xs text-muted-foreground"),
                            cls="py-4",
                        )
                        for value, label in (
                            (SPONSOR_ASKING_RATES, "published asking rates"),
                            (SPONSOR_CREATORS, "creators"),
                            (len(SPONSOR_NICHE_ROWS), "niches (n of 10 or more)"),
                            ("Nov 27, 2026", "captured"),
                        )
                    ],
                    cls="grid grid-cols-2 gap-x-4 border-y border-border sm:grid-cols-4",
                ),
                cls="mb-12",
            ),
            Section(
                H2(
                    "Asking rates by creator size",
                    cls="text-xl font-semibold text-foreground mb-2",
                ),
                P(
                    f"USD asking rates. Subscriber count was known for {SPONSOR_KNOWN_SIZE_ROWS} "
                    f"of {SPONSOR_ASKING_RATES} rows. All formats are included.",
                    cls="text-sm text-muted-foreground mb-5",
                ),
                P(
                    "The red box shows the middle 50%; the dot marks the median. "
                    "Positions use a shared logarithmic scale.",
                    cls="text-xs text-muted-foreground mb-5",
                ),
                P(
                    f"Captured {SPONSOR_CAPTURE_DATE}; recomputed {SPONSOR_RECOMPUTED_DATE}.",
                    cls="text-xs text-muted-foreground mb-3",
                ),
                _scale_ends(
                    tier_scale_min,
                    tier_scale_max,
                    "md:grid-cols-[8rem_minmax(0,1fr)_15rem] md:gap-5",
                ),
                Ol(
                    *tier_rows,
                    cls="divide-y divide-border rounded-lg border border-border px-4 sm:px-5",
                ),
                P(
                    "Tiers are grouped by subscriber count; individual creators are not priced by this chart.",
                    cls="mt-3 text-xs text-muted-foreground",
                ),
                Aside(
                    Strong("One tier, wide spread", cls="block font-semibold text-foreground mb-1"),
                    P(
                        "The Mid middle 50 percent spans $975 to $4,375, about 4.5 times inside one tier.",
                        cls="text-sm leading-relaxed text-muted-foreground",
                    ),
                    cls="mt-4 border-l-4 border-red-600 bg-muted/50 p-4",
                ),
                cls="mb-14",
            ),
            Section(
                H2("Niche rates", cls="text-xl font-semibold text-foreground mb-2"),
                P(
                    "Rates come from the sourced sample (510 asking rates, 357 creators), "
                    "not every creator in the linked lists.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-3",
                ),
                P(
                    "Published asking-rate medians in USD. Niches with fewer than 10 observations "
                    "are suppressed. The red box shows the middle 50%; the dot marks the median. "
                    "Positions use a shared logarithmic scale.",
                    cls="text-sm text-muted-foreground mb-5",
                ),
                P(
                    f"Captured {SPONSOR_CAPTURE_DATE}; recomputed {SPONSOR_RECOMPUTED_DATE}.",
                    cls="text-xs text-muted-foreground mb-3",
                ),
                _scale_ends(
                    niche_scale_min,
                    niche_scale_max,
                    "md:grid-cols-[12rem_minmax(0,1fr)_auto] md:gap-3",
                ),
                Ol(
                    *niche_rows,
                    cls="divide-y divide-border rounded-lg border border-border px-4 sm:px-5",
                ),
                P(
                    "Linked category names open ViralVibes creator lists.",
                    cls="text-xs text-muted-foreground mt-3",
                ),
                Aside(
                    Strong("Directional read", cls="block font-semibold text-foreground mb-1"),
                    P(
                        "Design has a $2,175 median ask (n=10), a small sample; treat it as directional.",
                        cls="text-sm leading-relaxed text-muted-foreground",
                    ),
                    cls="mt-4 border-l-4 border-red-600 bg-muted/50 p-4",
                ),
                id="niche-rates",
                cls="mb-14",
            ),
            Section(
                H2(
                    "Marketplace asking-rate samples",
                    cls="text-xl font-semibold text-foreground mb-2",
                ),
                P(
                    "Published marketplace asking rates measure storefront listings, not just creator-reported rates across the market.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-5",
                ),
                Div(
                    Table(
                        Caption(
                            f"Captured {SPONSOR_CAPTURE_DATE}; recomputed {SPONSOR_RECOMPUTED_DATE}.",
                            cls="px-2 py-3 text-left text-xs text-muted-foreground sm:px-4",
                        ),
                        Thead(
                            Tr(
                                Th(
                                    "Marketplace",
                                    scope="col",
                                    cls="w-[27%] px-2 py-3 text-left sm:px-4",
                                ),
                                Th(
                                    "Median ask",
                                    scope="col",
                                    cls="w-[21%] px-2 py-3 text-right sm:px-4",
                                ),
                                Th(
                                    "Middle-50% range",
                                    scope="col",
                                    cls="w-[38%] px-2 py-3 text-right sm:px-4",
                                ),
                                Th("n", scope="col", cls="w-[14%] px-2 py-3 text-right sm:px-4"),
                            ),
                            cls="bg-muted text-sm",
                        ),
                        Tbody(*marketplace_rows, cls="text-sm"),
                        cls="w-full table-fixed border-collapse text-xs sm:text-sm",
                    ),
                    cls="max-w-full overflow-x-auto rounded-md border border-border",
                ),
                P(
                    f"Source: benchmark-v2.csv recomputed {SPONSOR_RECOMPUTED_DATE}.",
                    cls="text-xs text-muted-foreground mt-3",
                ),
                cls="mb-14",
            ),
            Section(
                H2(
                    "External context for the benchmarks",
                    cls="text-xl font-semibold text-foreground mb-3",
                ),
                P(
                    "Independent samples help check the scale of the figures, but do not reproduce this dataset's mix of products and formats.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-4",
                ),
                Div(
                    Div(
                        H3("Nano tier", cls="text-sm font-semibold text-foreground mb-1"),
                        P(
                            "Influencer Advisory reports a $300 median and $88–$662 middle half for 12 under-10K integration quotes. ViralVibes' Nano tier is $450 (n=46; $242–$1,100), across mixed formats. The ranges overlap; treat this as directional context, since the samples and sponsored products differ.",
                            cls="text-sm leading-relaxed text-muted-foreground",
                        ),
                        cls="rounded-lg border border-border p-4",
                    ),
                    Div(
                        H3(
                            "YouTube marketplace listings",
                            cls="text-sm font-semibold text-foreground mb-1",
                        ),
                        P(
                            "Collabstr's 2026 report covers more than 472,000 packages and 21,000 collaborations. It reports a $311 average posted YouTube package price and a $255 average payout. Those averages are useful context for our $300 median listing ask (n=258), but average versus median and posted package versus completed collaboration are different measures.",
                            cls="text-sm leading-relaxed text-muted-foreground",
                        ),
                        cls="rounded-lg border border-border p-4",
                    ),
                    cls="grid gap-3 md:grid-cols-2",
                ),
                P(
                    "Passionfroot says creators set their own prices and services, and its platform focuses on B2B brand partnerships. That helps explain why its public listings are a useful comparison while also reflecting a B2B-skewed marketplace.",
                    cls="mt-4 text-sm leading-relaxed text-muted-foreground",
                ),
                P(
                    "Sources: ",
                    A(
                        "Influencer Advisory 2026 YouTube Creator Rates Report",
                        href="https://influenceradvisory.com/creator-rates-report/",
                        target="_blank",
                        rel="noopener noreferrer",
                        cls="underline underline-offset-4 hover:text-red-600",
                    ),
                    "; ",
                    A(
                        "Collabstr 2026 Influencer Marketing Report",
                        href="https://collabstr.com/2026-influencer-marketing-report",
                        target="_blank",
                        rel="noopener noreferrer",
                        cls="underline underline-offset-4 hover:text-red-600",
                    ),
                    "; ",
                    A(
                        "Passionfroot creator pricing",
                        href="https://www.passionfroot.me/creator-pricing",
                        target="_blank",
                        rel="noopener noreferrer",
                        cls="underline underline-offset-4 hover:text-red-600",
                    ),
                    ".",
                    cls="mt-3 text-xs leading-relaxed text-muted-foreground",
                ),
                cls="mb-14",
            ),
            Section(
                H2("Methodology and limitations", cls="text-xl font-semibold text-foreground mb-3"),
                P(
                    f"This dataset contains {SPONSOR_ASKING_RATES} published asking rates from {SPONSOR_CREATORS} creators, captured {SPONSOR_CAPTURE_DATE} and recomputed {SPONSOR_RECOMPUTED_DATE}. Asking rates only: gig listings and range rates are excluded. The set includes {SPONSOR_CLOSED_CARDS} closed deals, and no closed median is shown.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-4",
                ),
                P(
                    "These are self-selected public rate pages with a B2B and tech skew. Tech is the largest niche sample (n=82). Subscriber count is known for 250 of 510 rates. Some media kits date from 2020 to 2023; niches with fewer than 10 observations are suppressed. Formats are mixed.",
                    cls="text-sm leading-relaxed text-muted-foreground",
                ),
                cls="mb-14 border-y border-border py-8",
            ),
            Section(
                H2("References", cls="text-xl font-semibold text-foreground mb-3"),
                Ol(
                    Li(
                        f"Dataset: {SPONSOR_ASKING_RATES} published asking rates from {SPONSOR_CREATORS} creators, captured {SPONSOR_CAPTURE_DATE}, recomputed {SPONSOR_RECOMPUTED_DATE}. Asking rates only; gig listings and range rates excluded. {SPONSOR_CLOSED_CARDS} closed deals are in the set; no closed median is shown.",
                        cls="mb-3",
                    ),
                    Li(
                        "Passionfroot public creator listings: median ask $2,000 (n=150). ",
                        A(
                            "Passionfroot creator listings",
                            href="https://www.passionfroot.me/creators",
                            target="_blank",
                            rel="noopener noreferrer",
                            cls=_SOURCE_LINK_CLS,
                        ),
                        cls="mb-3",
                    ),
                    Li(
                        "Collabstr public influencer listings: median ask $300 (n=258). ",
                        A(
                            "Collabstr influencer listings",
                            href="https://collabstr.com/influencers",
                            target="_blank",
                            rel="noopener noreferrer",
                            cls=_SOURCE_LINK_CLS,
                        ),
                        cls="mb-3",
                    ),
                    Li(
                        "Category pages linked from the chart are ViralVibes creator lists; category counts are shown on the ",
                        A(
                            "lists categories page",
                            href="/lists/categories",
                            cls=_SOURCE_LINK_CLS,
                        ),
                        ".",
                        cls="mb-3",
                    ),
                    Li(
                        "Limitations: self-selected public rate pages, B2B and tech skew, Tech n=82 largest niche, subscriber count known for 250 of 510, some media kits dated 2020 to 2023, niches under n=10 suppressed, and formats mixed.",
                    ),
                    Li(
                        "Independent context: Influencer Advisory's 2026 report reports a $300 median (n=12) and $88–$662 middle half for under-10K integration quotes. Its sample is email quotes for integrations; ViralVibes Nano includes mixed formats.",
                        " ",
                        A(
                            "Read the report",
                            href="https://influenceradvisory.com/creator-rates-report/",
                            target="_blank",
                            rel="noopener noreferrer",
                            cls=_SOURCE_LINK_CLS,
                        ),
                        cls="mb-3",
                    ),
                    Li(
                        "Collabstr's 2026 report: YouTube averages are $311 per posted package and $255 per completed collaboration, across 472,000+ packages and 21,000 collaborations. These are averages, not medians.",
                        " ",
                        A(
                            "Read the report",
                            href="https://collabstr.com/2026-influencer-marketing-report",
                            target="_blank",
                            rel="noopener noreferrer",
                            cls=_SOURCE_LINK_CLS,
                        ),
                    ),
                    cls="list-decimal space-y-1 pl-5 text-sm leading-relaxed text-muted-foreground",
                ),
                cls="mb-14",
            ),
            Section(
                H2("Get the benchmark details", cls="text-xl font-semibold text-foreground mb-2"),
                P(
                    "There is no automated dataset download on this page. Contact ViralVibes "
                    "to ask about the benchmark or a creator-rate audit.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-5",
                ),
                A(
                    "Contact ViralVibes",
                    href="/contact",
                    cls=(
                        "inline-flex min-h-11 items-center justify-center rounded-md bg-red-600 "
                        "px-5 py-3 text-sm font-semibold text-white hover:bg-red-700 "
                        "focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 "
                        "focus-visible:outline-red-600"
                    ),
                ),
                id="benchmark-details",
                cls="mb-10",
            ),
            Section(
                H2("Source", cls="text-base font-semibold text-foreground mb-2"),
                P(
                    f"Benchmark v2 aggregates recomputed {SPONSOR_RECOMPUTED_DATE} from asking-rate listings captured {SPONSOR_CAPTURE_MONTH}. Marketplace references: Passionfroot and Collabstr public creator listings.",
                    cls="text-xs leading-relaxed text-muted-foreground",
                ),
                cls="border-t border-border pt-6",
            ),
            cls="max-w-4xl mx-auto px-4 py-8 sm:py-10",
        ),
    )
