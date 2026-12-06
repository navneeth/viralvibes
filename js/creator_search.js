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
