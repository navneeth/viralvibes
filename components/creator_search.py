"""Shared creator autocomplete field used by search surfaces."""

from urllib.parse import urlencode

from fasthtml.common import A, Div, Input
from monsterui.all import UkIcon

DEFAULT_CREATOR_SEARCH_TARGET = "creator-search-suggestions"
COMPARE_CREATOR_SEARCH_TARGET = "compare-creator-search-suggestions"
MONETIZATION_CREATOR_SEARCH_TARGET = "monetization-creator-search-suggestions"
CREATOR_SEARCH_SUGGESTION_TARGETS = frozenset(
    {
        DEFAULT_CREATOR_SEARCH_TARGET,
        COMPARE_CREATOR_SEARCH_TARGET,
        "global-creator-search-suggestions",
        "mobile-creator-search-suggestions",
        "home-creator-search-suggestions",
        MONETIZATION_CREATOR_SEARCH_TARGET,
    }
)


def CreatorSearchField(
    *,
    input_id: str,
    input_name: str = "search",
    suggestion_id: str,
    suggestion_params: dict[str, str] | None = None,
    placeholder: str,
    aria_label: str,
    value: str = "",
    input_cls: str = "w-full h-11 pl-10 pr-3 rounded-xl border border-border bg-background "
    "text-foreground text-sm placeholder:text-muted-foreground "
    "focus:outline-none focus:ring-2 focus:ring-primary/25 focus:border-primary transition-shadow",
    icon_cls: str = "absolute left-3.5 top-1/2 -translate-y-1/2 size-4 text-muted-foreground pointer-events-none",
    root_cls: str = "relative min-w-0",
    clear_href: str | None = None,
    autofocus: bool = False,
    required: bool = False,
) -> Div:
    """Render a search input with shared suggestions and keyboard behavior."""
    if suggestion_id not in CREATOR_SEARCH_SUGGESTION_TARGETS:
        raise ValueError(f"Unsupported creator-search target: {suggestion_id}")
    query_params = {"target": suggestion_id, **(suggestion_params or {})}
    query_params["target"] = suggestion_id

    return Div(
        Div(
            UkIcon("search", cls=icon_cls, aria_hidden="true"),
            Input(
                type="search",
                id=input_id,
                name=input_name,
                value=value,
                placeholder=placeholder,
                aria_label=aria_label,
                aria_autocomplete="list",
                aria_controls=suggestion_id,
                aria_expanded="false",
                aria_haspopup="listbox",
                role="combobox",
                autocomplete="off",
                autocapitalize="off",
                spellcheck="false",
                enterkeyhint="search",
                data_creator_search="true",
                hx_get=f"/creators/search-suggest?{urlencode(query_params)}",
                hx_target=f"#{suggestion_id}",
                hx_swap="outerHTML",
                hx_trigger="input changed delay:300ms",
                hx_sync="this:replace",
                autofocus=autofocus,
                required=required,
                cls=input_cls,
            ),
            (
                A(
                    "×",
                    href=clear_href,
                    aria_label="Clear search",
                    title="Clear search",
                    cls="absolute right-3 top-1/2 -translate-y-1/2 size-5 flex items-center "
                    "justify-center rounded-full bg-muted-foreground/20 hover:bg-muted-foreground/35 "
                    "text-foreground text-sm font-bold leading-none no-underline transition-colors",
                )
                if clear_href
                else None
            ),
            cls="relative flex min-w-0 items-center",
        ),
        Div(
            id=suggestion_id,
            role="listbox",
            aria_label="Creator search suggestions",
            hidden=True,
            cls="absolute left-0 right-0 top-full z-[70] mt-2 overflow-hidden rounded-xl "
            "border border-border bg-background shadow-xl",
        ),
        Div(
            id=f"{input_id}-status",
            role="status",
            aria_live="polite",
            aria_atomic="true",
            cls="sr-only",
        ),
        cls=root_cls,
    )
