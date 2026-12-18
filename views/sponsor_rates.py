"""Static, source-transparent sponsor-rate benchmark page."""

from __future__ import annotations

from fasthtml.common import *

SPONSOR_RATE_ROWS = (
    ("Nano", "Under 10K", 450, 242, 1100, 46),
    ("Micro", "10K-100K", 1500, 750, 2600, 103),
    ("Mid", "100K-500K", 2000, 975, 4375, 66),
    ("Macro", "500K-1M", 5000, 2200, 10000, 17),
    ("Mega", "1M+", 11750, 5250, 26625, 18),
)

SPONSOR_NICHE_ROWS = (
    ("Design", 2175, 10),
    ("Business", 2000, 21),
    ("Tech", 1500, 82),
    ("Gaming", 700, 19),
    ("Education", 600, 17),
    ("Finance", 540, 20),
    ("Home", 500, 11),
    ("Automotive", 475, 16),
    ("Food", 400, 15),
    ("Music", 400, 10),
    ("Lifestyle", 350, 16),
    ("Beauty", 350, 15),
    ("Travel", 275, 12),
    ("Comedy", 250, 15),
    ("Fitness", 225, 15),
    ("Sports", 150, 11),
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
SPONSOR_RECOMPUTED_DATE = "December 17, 2026"


def _money(value: int) -> str:
    return f"${value:,}"


def sponsor_rates_content() -> Main:
    rows = [
        Tr(
            Th(
                f"{tier} ({size})",
                scope="row",
                cls="px-4 py-3 text-left font-semibold whitespace-nowrap",
            ),
            Td(_money(median), cls="px-4 py-3 text-right tabular-nums whitespace-nowrap"),
            Td(
                f"{_money(low)} - {_money(high)}",
                cls="px-4 py-3 text-right tabular-nums whitespace-nowrap",
            ),
            Td(str(sample_count), cls="px-4 py-3 text-right tabular-nums whitespace-nowrap"),
            cls="border-t border-border",
        )
        for tier, size, median, low, high, sample_count in SPONSOR_RATE_ROWS
    ]
    max_niche_value = max(value for _name, value, _sample_count in SPONSOR_NICHE_ROWS)
    niche_rows = [
        Li(
            Div(
                Span(
                    f"{name} (n={sample_count})",
                    cls="w-32 shrink-0 whitespace-nowrap text-sm font-medium text-foreground",
                ),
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
                    cls="w-20 shrink-0 whitespace-nowrap text-right text-sm tabular-nums text-foreground",
                ),
                cls="flex items-center gap-3",
            ),
            cls="py-2",
        )
        for name, value, sample_count in SPONSOR_NICHE_ROWS
    ]
    marketplace_rows = [
        Tr(
            Th(
                A(source, href=url, target="_blank", rel="noopener noreferrer"),
                scope="row",
                cls="px-4 py-3 text-left font-semibold whitespace-nowrap",
            ),
            Td(_money(median), cls="px-4 py-3 text-right tabular-nums whitespace-nowrap"),
            Td(
                f"{_money(low)} - {_money(high)}",
                cls="px-4 py-3 text-right tabular-nums whitespace-nowrap",
            ),
            Td(str(sample_count), cls="px-4 py-3 text-right tabular-nums whitespace-nowrap"),
            cls="border-t border-border",
        )
        for source, url, median, low, high, sample_count in MARKETPLACE_RATE_ROWS
    ]

    return Main(
        Div(
            Section(
                P(
                    "VIRALVIBES BENCHMARK · UPDATED DECEMBER 2026",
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
                            (len(SPONSOR_NICHE_ROWS), "niches (n >= 10)"),
                            ("Nov 2026", "captured"),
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
                    f"USD asking rates. Subscriber count was known for {SPONSOR_KNOWN_SIZE_ROWS} "
                    f"of {SPONSOR_ASKING_RATES} rows; this table is that subset and includes all formats.",
                    cls="text-sm text-muted-foreground mb-5",
                ),
                Div(
                    Table(
                        Thead(
                            Tr(
                                Th(
                                    "Creator tier",
                                    scope="col",
                                    cls="px-4 py-3 text-left whitespace-nowrap",
                                ),
                                Th(
                                    "Asking median",
                                    scope="col",
                                    cls="px-4 py-3 text-right whitespace-nowrap",
                                ),
                                Th(
                                    "Middle-50% range",
                                    scope="col",
                                    cls="px-4 py-3 text-right whitespace-nowrap",
                                ),
                                Th("n", scope="col", cls="px-4 py-3 text-right whitespace-nowrap"),
                            ),
                            cls="bg-muted text-sm",
                        ),
                        Tbody(*rows, cls="text-sm"),
                        cls="w-full min-w-[640px] border-collapse text-sm",
                    ),
                    cls="max-w-full overflow-x-auto border border-border rounded-md",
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
                    "Median published asking rates in USD. Niches with fewer than 10 observations are suppressed.",
                    cls="text-sm text-muted-foreground mb-5",
                ),
                Ol(*niche_rows, cls="divide-y divide-border"),
                P(
                    "Bars are scaled to the highest niche median ($2,175). Values and sample sizes are shown in text.",
                    cls="text-xs text-muted-foreground mt-3",
                ),
                Aside(
                    Strong("Niche spread", cls="block font-semibold text-foreground mb-1"),
                    P(
                        "Design's $2,175 median is about 14 times Sports' $150. Tech has the largest sample (n=82); the page skews B2B and tech.",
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
                        Thead(
                            Tr(
                                Th(
                                    "Marketplace",
                                    scope="col",
                                    cls="px-4 py-3 text-left whitespace-nowrap",
                                ),
                                Th(
                                    "Median ask",
                                    scope="col",
                                    cls="px-4 py-3 text-right whitespace-nowrap",
                                ),
                                Th(
                                    "Middle-50% range",
                                    scope="col",
                                    cls="px-4 py-3 text-right whitespace-nowrap",
                                ),
                                Th("n", scope="col", cls="px-4 py-3 text-right whitespace-nowrap"),
                            ),
                            cls="bg-muted text-sm",
                        ),
                        Tbody(*marketplace_rows, cls="text-sm"),
                        cls="w-full min-w-[600px] border-collapse text-sm",
                    ),
                    cls="max-w-full overflow-x-auto border border-border rounded-md",
                ),
                P(
                    f"Source: benchmark-v2.csv recomputed {SPONSOR_RECOMPUTED_DATE}.",
                    cls="text-xs text-muted-foreground mt-3",
                ),
                cls="mb-14",
            ),
            Section(
                H2("Methodology and limitations", cls="text-xl font-semibold text-foreground mb-3"),
                P(
                    f"Asking rates creators publish themselves, not closed or paid prices. Self-selected professionalised slice. B2B and tech skew; subscriber count known for about half rows. Captured {SPONSOR_CAPTURE_MONTH}; some kits dated 2020 to 2023 flagged in source file. Niches n under 10 suppressed. Formats mixed.",
                    cls="text-sm leading-relaxed text-muted-foreground mb-4",
                ),
                P(
                    "The size table includes all formats and only rows with a known subscriber count. Marketplace samples represent asking prices displayed in storefronts. Only 6 closed deals are in the set; no closed-price median is presented.",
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
                    f"Benchmark v2 aggregates recomputed {SPONSOR_RECOMPUTED_DATE} from asking-rate listings captured {SPONSOR_CAPTURE_MONTH}. Marketplace references: Passionfroot and Collabstr public creator listings.",
                    cls="text-xs leading-relaxed text-muted-foreground",
                ),
                cls="border-t border-border pt-6",
            ),
            cls="max-w-4xl mx-auto px-4 py-8 sm:py-10",
        ),
    )
