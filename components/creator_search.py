"""Shared creator autocomplete field used by search surfaces."""

from urllib.parse import quote

from fasthtml.common import A, Div, Input, Script
from monsterui.all import UkIcon

DEFAULT_CREATOR_SEARCH_TARGET = "creator-search-suggestions"
CREATOR_SEARCH_SUGGESTION_TARGETS = frozenset(
    {
        DEFAULT_CREATOR_SEARCH_TARGET,
        "global-creator-search-suggestions",
        "mobile-creator-search-suggestions",
        "home-creator-search-suggestions",
    }
)

_KEYBOARD_SCRIPT = """
(() => {
    const initialize = () => {
        document.querySelectorAll("[data-creator-search]").forEach((input) => {
            if (input.dataset.creatorSearchReady) return;
            input.dataset.creatorSearchReady = "true";

            const listId = input.getAttribute("aria-controls");
            const status = document.getElementById(`${input.id}-status`);
            const list = () => document.getElementById(listId);
            const options = () => Array.from(list()?.querySelectorAll('[role="option"]') || []);
            const requestGenerations = new WeakMap();
            let generation = 0;
            const clearActive = () => {
                input.removeAttribute("aria-activedescendant");
                options().forEach((option) => option.setAttribute("aria-selected", "false"));
            };
            const setStatus = (message, visible = false) => {
                if (!status) return;
                status.textContent = message;
                status.className = visible
                    ? "absolute left-0 right-0 top-full z-[70] mt-2 rounded-xl border border-border bg-background px-4 py-3 text-sm text-muted-foreground shadow-lg"
                    : "sr-only";
            };
            const hideSuggestions = (message = "") => {
                generation += 1;
                input.dispatchEvent(new Event("htmx:abort"));
                const suggestionList = list();
                suggestionList?.replaceChildren();
                if (suggestionList) suggestionList.hidden = true;
                clearActive();
                input.setAttribute("aria-expanded", "false");
                setStatus(message);
            };

            input.addEventListener("input", () => {
                hideSuggestions(input.value.trim() ? "Searching creators…" : "");
            });

            input.addEventListener("keydown", (event) => {
                const matches = options();
                const activeIndex = matches.findIndex(
                    (option) => option.id === input.getAttribute("aria-activedescendant")
                );

                if ((event.key === "ArrowDown" || event.key === "ArrowUp") && matches.length) {
                    event.preventDefault();
                    const direction = event.key === "ArrowDown" ? 1 : -1;
                    const nextIndex = activeIndex < 0
                        ? (direction > 0 ? 0 : matches.length - 1)
                        : (activeIndex + direction + matches.length) % matches.length;
                    matches.forEach((option, index) => {
                        option.setAttribute("aria-selected", String(index === nextIndex));
                    });
                    input.setAttribute("aria-activedescendant", matches[nextIndex].id);
                    setStatus(matches[nextIndex].getAttribute("aria-label") || "Creator selected");
                } else if (event.key === "Enter" && activeIndex >= 0) {
                    event.preventDefault();
                    matches[activeIndex].click();
                } else if (event.key === "Escape") {
                    if (input.getAttribute("aria-expanded") === "true") {
                        event.preventDefault();
                        event.stopPropagation();
                        hideSuggestions("Suggestions dismissed");
                    } else {
                        const dialog = input.closest("dialog[open]");
                        if (dialog) {
                            event.preventDefault();
                            hideSuggestions();
                            dialog.close();
                        }
                    }
                }
            });

            document.body.addEventListener("htmx:beforeRequest", (event) => {
                if (event.detail.elt === input && input.value.trim()) {
                    requestGenerations.set(event.detail.xhr, {
                        generation,
                        query: input.value.trim(),
                    });
                    setStatus("Searching creators…");
                }
            });

            document.body.addEventListener("htmx:beforeSwap", (event) => {
                if (event.detail.target?.id !== listId) return;
                const request = requestGenerations.get(event.detail.xhr);
                if (request && (
                    request.generation !== generation || request.query !== input.value.trim()
                )) {
                    event.detail.shouldSwap = false;
                }
            });

            document.body.addEventListener("htmx:afterSwap", (event) => {
                if (event.detail.target?.id !== listId) return;
                const request = requestGenerations.get(event.detail.xhr);
                if (request && (
                    request.generation !== generation || request.query !== input.value.trim()
                )) return;
                clearActive();
                const matches = options();
                const suggestionList = list();
                if (suggestionList) suggestionList.hidden = matches.length === 0;
                input.setAttribute("aria-expanded", String(matches.length > 0));
                if (matches.length) {
                    setStatus(`${matches.length} creator suggestions available. Use the arrow keys to choose.`);
                } else if (input.value.trim()) {
                    setStatus("No quick matches. Press Enter to search all creators.", true);
                } else {
                    setStatus("");
                }
            });

            const handleRequestFailure = (event) => {
                if (event.detail.elt !== input && event.detail.requestConfig?.elt !== input) return;
                const request = requestGenerations.get(event.detail.xhr);
                if (request && (
                    request.generation !== generation || request.query !== input.value.trim()
                )) return;
                hideSuggestions();
                setStatus("Quick matches unavailable. Press Enter to search all creators.", true);
            };
            ["htmx:responseError", "htmx:sendError", "htmx:timeout"].forEach((eventName) => {
                document.body.addEventListener(eventName, handleRequestFailure);
            });

            input.addEventListener("blur", (event) => {
                if (!list()?.contains(event.relatedTarget)) hideSuggestions();
            });

            document.addEventListener("pointerdown", (event) => {
                if (input.contains(event.target) || list()?.contains(event.target)) return;
                hideSuggestions();
            });
        });
    };

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", initialize, { once: true });
    } else {
        initialize();
    }
})();
"""


def CreatorSearchField(
    *,
    input_id: str,
    suggestion_id: str,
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
    include_behavior: bool = True,
) -> Div:
    """Render a search input with shared suggestions and keyboard behavior."""
    if suggestion_id not in CREATOR_SEARCH_SUGGESTION_TARGETS:
        raise ValueError(f"Unsupported creator-search target: {suggestion_id}")

    return Div(
        Div(
            UkIcon("search", cls=icon_cls, aria_hidden="true"),
            Input(
                type="search",
                id=input_id,
                name="search",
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
                hx_get=f"/creators/search-suggest?target={quote(suggestion_id, safe='')}",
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
        Script(_KEYBOARD_SCRIPT) if include_behavior else None,
        cls=root_cls,
    )
