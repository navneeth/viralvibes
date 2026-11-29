"""Public explanation of the creator earnings estimate."""

from fasthtml.common import A, Div, H1, H2, P, Span

from utils.revenue_model import DEFAULT_PARAMETERS


_SOURCE_LINK_CLASS = "underline underline-offset-2 text-primary hover:opacity-80"


def methodology_page_content() -> Div:
    """Render the public explanation without exposing internal model parameters."""
    return Div(
        Div(
            Span(
                "RESEARCH NOTES  /  ESTIMATION",
                cls="text-xs font-semibold uppercase tracking-[0.18em] text-primary",
            ),
            H1(
                "A clear view of the estimate.",
                cls="text-4xl sm:text-5xl font-bold tracking-tight text-foreground mt-4",
            ),
            P(
                "ViralVibes models a broad monthly YouTube ad-revenue scenario from public "
                "channel information. It is designed for comparison and discovery, not as a "
                "claim about what a creator earns.",
                cls="text-lg leading-relaxed text-muted-foreground mt-5 max-w-3xl",
            ),
            cls="py-12 sm:py-16 border-b border-border/70",
        ),
        Div(
            Div(
                H2("The model, at a glance", cls="text-xl font-semibold mb-3"),
                P(
                    "The estimate brings together public channel scale, view history and "
                    "recent activity when available, with broad content and channel-market "
                    "context. Those signals are used to form a monthly ad-revenue scenario "
                    "and a range that makes uncertainty visible."
                ),
                P(
                    "We do not have access to a creator's YouTube Studio analytics, "
                    "monetization status, or actual payout data. Public channel views are not "
                    "the same as monetized playbacks."
                ),
                cls="rounded-2xl border border-border bg-card p-6 sm:p-8 space-y-4",
            ),
            Div(
                H2("What the estimate covers", cls="text-xl font-semibold mb-3"),
                P(
                    "The figure is an illustrative monthly advertising scenario. It excludes "
                    "sponsorships, merchandise, memberships, fan funding, and other business "
                    "income. It should not be read as a creator's total revenue."
                ),
                cls="rounded-2xl border border-border bg-card p-6 sm:p-8",
            ),
            cls="grid gap-5 lg:grid-cols-2 py-8",
        ),
        Div(
            H2("Why the range matters", cls="text-2xl font-semibold mb-3"),
            P(
                "A single public number can look more certain than the evidence allows. "
                "The displayed range represents plausible scenarios around the model's "
                "central estimate; it is not a statistical confidence interval, guarantee, "
                "or forecast of an individual channel's next payment."
            ),
            P(
                "The confidence label is qualitative. It summarizes the strength and "
                "consistency of the public signals available to the model; it is not a "
                "probability that the estimate is correct. Missing or stale public data can "
                "make any estimate less informative."
            ),
            P(
                "The estimator has not been independently validated against a representative "
                "set of creator-reported YouTube earnings. Treat the results as directional, "
                "not as verified revenue data."
            ),
            cls="rounded-2xl bg-muted/40 border border-border p-6 sm:p-8 space-y-3",
        ),
        Div(
            H2(
                "Country is channel context, not audience geography",
                cls="text-2xl font-semibold mb-3",
            ),
            P(
                "For country context, ViralVibes uses the country associated with the channel "
                "in YouTube's branding settings (brandingSettings.channel.country). YouTube "
                "describes snippet.country as the associated country and documents the "
                "branding setting as the value used to set it. This is a channel-level "
                "country-of-residence setting, not a measure of where viewers live."
            ),
            P(
                "ViralVibes does not receive audience-geography data for this estimate. If "
                "the channel country is missing or unrecognized, the model uses a general "
                "default market context instead of assuming the channel is based in the US."
            ),
            A(
                "YouTube Data API channel fields",
                href="https://developers.google.com/youtube/data/reference/rest/v3/channels",
                target="_blank",
                rel="noopener noreferrer",
                cls=_SOURCE_LINK_CLASS,
            ),
            Span(" · "),
            A(
                "Manage channel country settings",
                href="https://support.google.com/youtube/answer/2976814?hl=en",
                target="_blank",
                rel="noopener noreferrer",
                cls=_SOURCE_LINK_CLASS,
            ),
            cls="py-8 space-y-3",
        ),
        Div(
            H2("What YouTube discloses", cls="text-2xl font-semibold mb-3"),
            P(
                "YouTube documents different revenue-sharing arrangements for Watch Page "
                "ads and Shorts Feed ads. Watch Page earnings are based on eligible net ad "
                "revenue, while Shorts earnings are allocated through a Creator Pool. These "
                "partner terms explain why one universal rate cannot be applied to every "
                "public view; they do not reveal an individual channel's actual earnings."
            ),
            P(
                "YouTube also distinguishes advertiser-facing CPM from creator-facing RPM. "
                "RPM is based on actual Analytics revenue after revenue share and includes "
                "views that may not have been monetized. ViralVibes cannot calculate that "
                "private metric from public channel data."
            ),
            Div(
                A(
                    "YouTube Partner earnings overview",
                    href="https://support.google.com/youtube/answer/72902?hl=en",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls=_SOURCE_LINK_CLASS,
                ),
                Span(" · "),
                A(
                    "How Shorts revenue sharing works",
                    href="https://support.google.com/youtube/answer/12504220?hl=en",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls=_SOURCE_LINK_CLASS,
                ),
                Span(" · "),
                A(
                    "RPM and CPM in YouTube Analytics",
                    href="https://support.google.com/youtube/answer/9314357?hl=en",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls=_SOURCE_LINK_CLASS,
                ),
                cls="text-sm",
            ),
            cls="rounded-2xl border border-border bg-card p-6 sm:p-8 space-y-3",
        ),
        Div(
            H2("Important limitations", cls="text-2xl font-semibold mb-3"),
            P(
                "Actual revenue can vary with monetization eligibility, ad availability, "
                "viewer location, content suitability, video format, rights claims, season, "
                "and other factors that public channel data does not show. Public statistics "
                "can also change or lag behind a creator's current performance."
            ),
            P(
                "Use this estimate as a directional reference when comparing channels. For "
                "their own earnings, creators should use the revenue reports in YouTube Studio."
            ),
            Div(
                Span("Estimator release", cls="text-sm text-muted-foreground"),
                Span(
                    DEFAULT_PARAMETERS.version,
                    cls="font-mono text-sm text-foreground",
                ),
                cls="flex flex-wrap items-center gap-2 pt-2 border-t border-border/70",
            ),
            A(
                "Browse creator profiles →",
                href="/creators",
                cls="inline-flex text-sm font-medium text-primary underline underline-offset-2 mt-2",
            ),
            cls="rounded-2xl bg-foreground/[0.03] border border-border p-6 sm:p-8 space-y-3 mb-12",
        ),
        cls="max-w-5xl mx-auto px-4",
    )
