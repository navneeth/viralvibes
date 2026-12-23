"""Pricing page — Free and Pro tiers."""

from __future__ import annotations

from fasthtml.common import *
from monsterui.all import *

from services.pricing import PRO_PRICE_USD

# ---------------------------------------------------------------------------
# Pricing data — single source of truth for all tier details
# ---------------------------------------------------------------------------
_PRICING = {
    "pro": {
        "monthly": f"${PRO_PRICE_USD['month']}",
        "annual": f"${PRO_PRICE_USD['year'] // 12}",
        "annual_total": f"${PRO_PRICE_USD['year']}",
        "annual_savings": f"${PRO_PRICE_USD['month'] * 12 - PRO_PRICE_USD['year']}",
    },
    "free": {},
}

# ---------------------------------------------------------------------------
# Billing toggle JS — annual is the default selected state
# ---------------------------------------------------------------------------
_TOGGLE_SCRIPT = Script(
    f"""
(function () {{
    var annual = true;
    var data = {{
        'pro-price':      ['{_PRICING["pro"]["annual_total"]}', '{_PRICING["pro"]["monthly"]}'],
        'pro-unit':       ['/yr', '/mo'],
        'pro-billing':    ['Equivalent to {_PRICING["pro"]["annual"]}/month', 'Billed monthly'],
    }};
    function apply(announce) {{
        var i = annual ? 0 : 1;
        for (var id in data) {{ document.getElementById(id).textContent = data[id][i]; }}
        var thumb  = document.getElementById('toggle-thumb');
        var toggle = document.getElementById('billing-toggle');
        thumb.style.transform = annual ? 'translateX(0)' : 'translateX(-24px)';
        toggle.classList.toggle('bg-red-500', annual);
        toggle.classList.toggle('bg-muted-foreground/40', !annual);
        toggle.setAttribute('aria-pressed', String(annual));
        var monthlyLabel = document.getElementById('billing-monthly-label');
        var annualLabel = document.getElementById('billing-annual-label');
        if (monthlyLabel && annualLabel) {{
            monthlyLabel.classList.toggle('font-semibold', !annual);
            monthlyLabel.classList.toggle('text-foreground', !annual);
            monthlyLabel.classList.toggle('text-muted-foreground', annual);
            annualLabel.classList.toggle('font-semibold', annual);
            annualLabel.classList.toggle('text-foreground', annual);
            annualLabel.classList.toggle('text-muted-foreground', !annual);
        }}
        // Only update the sr-only live region on explicit user interaction
        if (announce) {{
            var label = document.getElementById('billing-period-text');
            if (label) label.textContent = annual ? 'Annual billing selected' : 'Monthly billing selected';
        }}
        // Update hidden interval fields in checkout forms
        var interval = annual ? 'year' : 'month';
        document.querySelectorAll('input[name="interval"]').forEach(function(el) {{
            el.value = interval;
        }});
    }}
    window.toggleBilling = function () {{ annual = !annual; apply(true); }};
    apply();
}}());
"""
)


# ---------------------------------------------------------------------------
# Shared micro-components
# ---------------------------------------------------------------------------


def _check(color: str = "green") -> UkIcon:
    return UkIcon("check", cls=f"w-4 h-4 text-{color}-500 mt-0.5 flex-shrink-0")


def _feature(text: str, bold: bool = False, color: str = "green") -> Li:
    return Li(
        Div(
            _check(color),
            Span(
                text,
                cls=f"text-sm {'text-foreground font-semibold' if bold else 'text-muted-foreground'}",
            ),
            cls="flex items-start gap-2.5",
        ),
    )


# ---------------------------------------------------------------------------
# Pricing cards
# ---------------------------------------------------------------------------


def _free_cta_target(is_authenticated: bool) -> tuple[str, str]:
    """Return (href, label) for the free-tier CTA based on auth state."""
    if is_authenticated:
        return "/creators", "Go to creators"
    return "/signup?return_url=/creators", "Create free account"


def _free_card(is_authenticated: bool) -> Div:
    cta_href, cta_label = _free_cta_target(is_authenticated)
    return Div(
        Div(
            P(
                "Free",
                cls="text-sm font-semibold text-muted-foreground uppercase tracking-wider mb-2",
            ),
            Div(
                Span("$0", cls="text-5xl font-extrabold text-foreground"),
                Span("/mo", cls="text-muted-foreground text-sm ml-1 mb-2"),
                cls="flex items-end",
            ),
            cls="mb-6",
        ),
        A(
            cta_label,
            href=cta_href,
            cls=(
                "block w-full text-center font-semibold text-sm py-2.5 mb-8 rounded-lg "
                "border-2 border-border text-foreground hover:border-foreground transition-colors"
            ),
        ),
        Ul(
            _feature("Browse 1M+ creators & rankings"),
            _feature("Full creator profiles"),
            _feature("Growth Blueprint for any channel"),
            _feature("Side-by-side creator comparison"),
            _feature("Full playlist analysis (free account required)"),
            _feature("Saved playlist dashboards"),
            _feature("Outreach workspace & contact export"),
            _feature("Saved favourites & list bookmarks"),
            cls="space-y-3",
        ),
        cls="bg-background rounded-2xl border border-border p-8 flex flex-col h-full",
    )


def _checkout_hint(is_authenticated: bool) -> P:
    message = (
        "Enter a card in Stripe Checkout to start your 7-day trial. No charge during the trial."
        if is_authenticated
        else "Sign in with Google, then enter a card in Stripe Checkout to start your 7-day trial. "
        "No charge during the trial."
    )
    return P(
        message,
        cls="text-xs text-muted-foreground text-center mt-2 mb-8",
    )


def _pro_card(is_authenticated: bool) -> Div:
    cta_label = "Start Pro free for 7 days" if is_authenticated else "Start Pro trial with Google"
    return Div(
        # "Most popular" badge positioned above the card border
        Div(
            Span(
                "For deeper research",
                cls="px-4 py-1 bg-red-500 text-white text-xs font-bold uppercase tracking-wider rounded-full",
            ),
            cls="absolute -top-3.5 left-1/2 -translate-x-1/2 whitespace-nowrap",
        ),
        Div(
            P("Pro", cls="text-sm font-semibold text-red-600 uppercase tracking-wider mb-2"),
            Div(
                Span(id="pro-price", cls="text-5xl font-extrabold text-foreground"),
                Span(id="pro-unit", cls="text-muted-foreground text-sm ml-1 mb-2"),
                cls="flex items-end",
            ),
            P(id="pro-billing", cls="text-xs text-muted-foreground mt-1"),
            cls="mb-6",
        ),
        Form(
            Input(type="hidden", name="plan", value="pro"),
            Input(type="hidden", name="interval", value="year"),
            Button(
                cta_label,
                type="submit",
                cls=(
                    ButtonT.primary,
                    "block w-full text-center font-semibold text-sm py-2.5"
                    + (" mb-4" if is_authenticated else ""),
                ),
            ),
            method="post",
            action="/billing/checkout",
        ),
        _checkout_hint(is_authenticated),
        Ul(
            _feature("Everything in Free", bold=True, color="red"),
            _feature("Export playlist analysis as CSV or JSON", color="red"),
            _feature(
                "Watchlist Pulse: estimated 30-day growth ranking for your 50 most recently saved creators",
                color="red",
            ),
            cls="space-y-3",
        ),
        cls=(
            "bg-background rounded-2xl p-8 flex flex-col h-full relative "
            "ring-2 ring-red-500 shadow-xl shadow-red-500/10"
        ),
    )


# ---------------------------------------------------------------------------
# Billing period toggle UI
# ---------------------------------------------------------------------------


def _billing_toggle() -> Div:
    return Div(
        Span(
            "Monthly",
            id="billing-monthly-label",
            cls="text-sm font-medium text-muted-foreground transition-colors",
        ),
        Button(
            Span(
                id="toggle-thumb",
                cls="absolute top-0.5 right-0.5 w-5 h-5 bg-background rounded-full shadow transition-transform",
            ),
            id="billing-toggle",
            onclick="toggleBilling()",
            cls="relative w-12 h-6 bg-red-500 rounded-full transition-colors focus:outline-none ml-3",
            type="button",
            aria_label="Toggle billing period",
            aria_pressed="true",
        ),
        Div(
            Span(
                "Annual",
                id="billing-annual-label",
                cls="text-sm font-semibold text-foreground transition-colors",
            ),
            Span(
                f"Save {_PRICING['pro']['annual_savings']}/year",
                cls=(
                    "ml-1.5 px-1.5 py-0.5 text-xs font-semibold rounded-full "
                    "bg-green-100 text-green-700 dark:bg-green-900/30 dark:text-green-400"
                ),
            ),
            cls="flex items-center ml-3",
        ),
        # Visually-hidden live region — announces current state to screen readers only
        Span(
            id="billing-period-text",
            aria_live="polite",
            cls="sr-only",
        ),
        cls="flex items-center justify-center mb-14",
    )


# ---------------------------------------------------------------------------
# Bottom CTA strip
# ---------------------------------------------------------------------------


def _bottom_cta(is_authenticated: bool) -> Div:
    cta_href, _ = _free_cta_target(is_authenticated)
    cta_label = "Start browsing creators" if is_authenticated else "Create free account"
    return Div(
        P(
            "Still deciding?",
            cls="text-xs font-semibold text-muted-foreground uppercase tracking-widest mb-3",
        ),
        H3(
            "Start free today. Upgrade when you are ready.",
            cls="text-2xl font-bold text-foreground mb-2",
        ),
        P(
            "Browse creators and analyze playlists free. Upgrade when you need exportable reports and a growth-ranked watchlist.",
            cls="text-muted-foreground mb-6",
        ),
        A(
            UkIcon("arrow-right", cls="w-4 h-4"),
            Span(cta_label),
            href=cta_href,
            cls="inline-flex items-center gap-2 px-6 py-3 rounded-lg bg-red-500 hover:bg-red-600 text-white font-semibold transition-colors",
        ),
        cls="mt-10 bg-muted rounded-2xl px-8 py-10 text-center border border-border",
    )


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


_ERROR_MESSAGES = {
    "config": "Payment processing is not yet available. Please try again later or contact support.",
    "stripe": "Something went wrong with payment processing. Please try again.",
}


def _error_banner(error: str) -> Alert | None:
    """Return a MonsterUI Alert for checkout errors, or None if no error."""
    msg = _ERROR_MESSAGES.get(error)
    if not msg:
        return None
    return Alert(
        UkIcon("alert-circle", cls="w-5 h-5 flex-shrink-0"),
        P(msg, cls="text-sm"),
        cls=(AlertT.error, "mb-8 flex items-center gap-3"),
    )


def pricing_page_content(error: str = "", *, is_authenticated: bool) -> Div:
    """Full pricing page body — passed directly to Titled() route handler."""
    banner = _error_banner(error)
    return Div(
        *([] if banner is None else [banner]),
        # ── Page header ────────────────────────────────────────────────────
        Div(
            P("Pricing", cls="text-sm font-semibold text-red-600 uppercase tracking-widest mb-3"),
            H1(
                "Simple, transparent pricing",
                cls="text-5xl font-extrabold text-foreground mb-4",
            ),
            P(
                "Discover creators and analyze playlists free. Upgrade for reusable reports and growth tracking.",
                cls="text-xl text-muted-foreground max-w-xl mx-auto",
            ),
            cls="text-center mb-12",
        ),
        # ── Annual / monthly toggle ────────────────────────────────────────
        _billing_toggle(),
        # ── Pricing cards ─────────────────────────────────────────────────
        # items-start so the Pro card badge overflow doesn't clip siblings
        Div(
            _free_card(is_authenticated),
            _pro_card(is_authenticated),
            cls="grid grid-cols-1 md:grid-cols-2 gap-8 items-start max-w-4xl mx-auto",
        ),
        # ── Trust strip ───────────────────────────────────────────────────
        P(
            "7-day free trial \u00b7 Card required in Stripe Checkout \u00b7 Cancel before the trial ends to avoid a charge",
            cls="text-center text-sm text-muted-foreground mt-10",
        ),
        # ── Bottom CTA ────────────────────────────────────────────────────
        _bottom_cta(is_authenticated),
        # ── Billing toggle script ─────────────────────────────────────────
        _TOGGLE_SCRIPT,
        cls="max-w-5xl mx-auto px-4 py-24",
    )
