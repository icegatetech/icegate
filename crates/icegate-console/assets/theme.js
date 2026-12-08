// Theme mode: "light", "dark" or "system".
// Loaded blocking in <head> so the `dark` class (Basecoat's dark-mode switch) is set
// before first paint.
//
// The mode lives in memory for the page's life. localStorage, under `themeMode`, only supplies
// it at load and keeps a choice for the next page: storage can be blocked or full, and neither
// may cost the user the choice made on this page.
(function () {
  var KEY = "themeMode";
  var MODES = ["system", "light", "dark"];
  var darkScheme = window.matchMedia("(prefers-color-scheme: dark)");

  function readStoredMode() {
    try {
      var stored = window.localStorage.getItem(KEY);
      return MODES.indexOf(stored) >= 0 ? stored : "system";
    } catch (_) {
      return "system";
    }
  }

  function storeMode(chosen) {
    try {
      window.localStorage.setItem(KEY, chosen);
    } catch (_) {
      // The choice still holds for this page; only the next page falls back to the stored one.
    }
  }

  var mode = readStoredMode();

  // Queried on every call: an htmx swap or history restore can replace the label element.
  function showMode() {
    var label = document.querySelector("[data-theme-label]");
    if (label) {
      label.textContent = mode;
    }
  }

  function applyMode() {
    var dark = mode === "dark" || (mode === "system" && darkScheme.matches);
    document.documentElement.classList.toggle("dark", dark);
    showMode();
  }

  applyMode();

  // Re-applies the mode held in memory, so a system change matters only in `system` mode and
  // never overrides a choice of `light` or `dark`.
  darkScheme.addEventListener("change", applyMode);

  document.addEventListener("DOMContentLoaded", showMode);
  document.addEventListener("htmx:afterSwap", showMode);
  document.addEventListener("htmx:historyRestore", showMode);

  // Delegated from the document, as `copy.js` does, so a button swapped in later works without
  // being bound again.
  document.addEventListener("click", function (event) {
    if (!event.target.closest("[data-theme-toggle]")) {
      return;
    }
    mode = MODES[(MODES.indexOf(mode) + 1) % MODES.length];
    storeMode(mode);
    applyMode();
  });
})();
