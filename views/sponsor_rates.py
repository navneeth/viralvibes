"""Static, source-transparent sponsor-rate benchmark mockup."""

from __future__ import annotations

from fasthtml.common import *

SPONSOR_RATE_ROWS = (
    ("Nano", 365, None, None, None),
    ("Micro", 1500, None, None, None),
    ("Mid", 2000, None, None, None),
    ("Macro", 5000, None, None, None),
    ("Mega", 6250, None, None, None),
)

SPONSOR_NICHE_ROWS = (("Design", 2175), ("Sports", 150))
SPONSOR_BENCHMARK_CARDS = 556
SPONSOR_BENCHMARK_CREATORS = 386
SPONSOR_BENCHMARK_NICHES = 16
SPONSOR_ASKING_CARDS = 530
SPONSOR_CLOSED_CARDS = 6


def _money(value: int | None) -> str:
    return f"${value:,}" if value is not None else "Pending source data"


def sponsor_rates_content() -> Main:
    rows = [
        Tr(
            Th(tier, scope="row", cls="px-4 py-3 text-left font-semibold"),
            Td(_money(median), cls="px-4 py-3 text-right tabular-nums whitespace-nowrap"),
            Td(
                (
                    f"{_money(low)} - {_money(high)}"
                    if low is not None and high is not None
                    else "Pending"
                ),
                cls="px-4 py-3 text-right text-muted-foreground whitespace-nowrap",
            ),
            Td(
                str(sample_count) if sample_count is not None else "Pending",
                cls="px-4 py-3 text-right text-muted-foreground whitespace-nowrap",
            ),
            cls="border-t border-border",
        )
        for tier, median, low, high, sample_count in SPONSOR_RATE_ROWS
    ]
    max_niche_value = max(value for _name, value in SPONSOR_NICHE_ROWS)
    niche_rows = [
        Li(
            Div(
                Span(name, cls="w-20 shrink-0 text-sm font-medium text-foreground"),
                Div(
                    Div(
                        cls="h-3 rounded-sm bg-red-600",
                        style=f"width: {value / max_niche_value * 100:.1f}%",
                        aria_hidden="true",
                    ),
                    cls="h-3 flex-1 overflow-hidden rounded-sm bg-muted",
                ),
                Span(
                    f"${value:,}",
                    cls="w-20 shrink-0 text-right text-sm tabular-nums text-foreground",
                ),
                cls="flex items-center gap-3",
            ),
            cls="py-2",
        )
        for name, value in SPONSOR_NICHE_ROWS
    ]
    total_classified = SPONSOR_ASKING_CARDS + SPONSOR_CLOSED_CARDS
    count_gap = SPONSOR_BENCHMARK_CARDS - total_classified

    return Main(
        Div(
            Section(
                P(
                    "VIRALVIBES BENCHMARK - NOVEMBER 2026",
                    cls="text-xs font-semibold tracking-widest text-red-600 mb-4",
                ),
                H1(
                    "YouTube creator sponsorship asking rates",
                    cls="max-w-3xl text-3xl sm:text-4xl font-bold leading-tight text-foreground mb-4",
                ),
                P(
                    f"A reference snapshot covering {SPONSOR_BENCHMARK_CARDS} rate cards "
                    f"from {SPONSOR_BENCHMARK_CREATORS} creators. Figures are USD asking "
                    "medians, not confirmed deal prices.",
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
                            (SPONSOR_BENCHMARK_CARDS, "rate cards"),
                            (SPONSOR_BENCHMARK_CREATORS, "creators"),
                            (SPONSOR_BENCHMARK_NICHES, "niches reported"),
                            ("Nov 2026", "asking-rate period"),
                        )
                    ],
                    cls="grid grid-cols-2 gap-x-4 border-y border-border sm:grid-cols-4",
                ),
                cls="mb-12",
            ),
            Section(
                H2(
                    "Asking medians by creator size",
                    cls="text-xl font-semibold text-foreground mb-2",
                ),
                P(
                    "USD per sponsorship. Middle-50% ranges and tier sample counts are not "
                    "available in this mockup.",
                    cls="text-sm text-muted-foreground mb-5",
                ),
                Div(
                    Table(
                        Thead(
                            Tr(
                                Th("Creator tier", scope="col", cls="px-4 py-3 text-left"),
                                Th("Asking median", scope="col", cls="px-4 py-3 text-right"),
                                Th("Middle-50% range", scope="col", cls="px-4 py-3 text-right"),
                                Th("n", scope="col", cls="px-4 py-3 text-right"),
                            ),
                            cls="bg-muted text-sm",
                        ),
                        Tbody(*rows, cls="text-sm"),
                        cls="w-full min-w-[620px] border-collapse text-sm",
                    ),
                    cls="overflow-x-auto border border-border rounded-md",
                ),
                cls="mb-14",
            ),
            Section(
                H2("Niche rates", cls="text-xl font-semibold text-foreground mb-2"),
                P(
                    "Two of the 16 reported niche values are available in the supplied brief. "
                    "The other 14 are omitted rather than estimated.",
                    cls="text-sm text-muted-foreground mb-5",
                ),
                Ol(*niche_rows, cls="divide-y divide-border"),
                P(
                    "Known endpoints only - bars scaled to the highest supplied value ($2,175).",
                    cls="text-xs text-muted-foreground mt-3",
                ),
                id="niche-rates",
                cls="mb-14",
            ),
            Section(
                H2(
                    "Asking rates and closed prices",
                    cls="text-xl font-semibold text-foreground mb-2",
                ),
                P(
                    "The supplied summary reports 530 asking cards and 6 closed-price records. "
                    "Six closed observations are too few to present as a market benchmark.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-5",
                ),
                Div(
                    *[
                        Div(
                            Strong(
                                f"{count:,}",
                                cls="block text-2xl font-bold tabular-nums text-foreground",
                            ),
                            Span(label, cls="mt-1 block text-sm text-muted-foreground"),
                            cls="border border-border p-4",
                        )
                        for count, label in (
                            (SPONSOR_ASKING_CARDS, "asking-rate cards"),
                            (SPONSOR_CLOSED_CARDS, "closed-price records"),
                        )
                    ],
                    cls="grid grid-cols-1 gap-3 sm:grid-cols-2",
                ),
                Aside(
                    Strong(
                        "Count reconciliation needed",
                        cls="block font-semibold text-foreground mb-1",
                    ),
                    P(
                        f"The supplied total is {SPONSOR_BENCHMARK_CARDS} cards, while "
                        f"{SPONSOR_ASKING_CARDS} asking + {SPONSOR_CLOSED_CARDS} closed = "
                        f"{total_classified}; {count_gap} cards are not explained by that split.",
                        cls="text-sm leading-relaxed text-muted-foreground",
                    ),
                    cls="mt-4 border-l-4 border-amber-500 bg-muted/50 p-4",
                ),
                P(
                    "The source summary says formats are mixed. Until rates can be separated "
                    "by deliverable, treat these figures as directional and not directly comparable.",
                    cls="text-sm leading-relaxed text-muted-foreground mt-4",
                ),
                cls="mb-14",
            ),
            Section(
                H2("Methodology and limitations", cls="text-xl font-semibold text-foreground mb-3"),
                P(
                    "The figures shown here are the values supplied for a November 2026 "
                    "ViralVibes benchmark summary. The underlying CSV was not available when "
                    "this mockup was prepared, so ranges, per-tier sample sizes, and most "
                    "niche values are pending source data.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-4",
                ),
                P(
                    "Collabstr and SponsorBloom comparisons are not included: no comparable "
                    "figures or source URLs were supplied. Asking rates are not closed prices.",
                    cls="text-sm leading-relaxed text-muted-foreground",
                ),
                cls="mb-14 border-y border-border py-8",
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
                    "ViralVibes benchmark summary supplied for this mockup; observation period "
                    "reported as November 2026. Raw data and external comparison sources are "
                    "pending verification.",
                    cls="text-xs leading-relaxed text-muted-foreground",
                ),
                cls="border-t border-border pt-6",
            ),
            cls="max-w-4xl mx-auto px-4 py-8 sm:py-10",
        ),
    )
