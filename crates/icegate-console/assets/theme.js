// Theme mode: "light", "dark" or "system", kept in localStorage under `themeMode`.
// Loaded blocking in <head> so the `dark` class (Basecoat's dark-mode switch) is set
// before first paint.
(function () {
  var KEY = "themeMode";
  var MODES = ["system", "light", "dark"];

  function readMode() {
    try {
      var stored = window.localStorage.getItem(KEY);
      return MODES.indexOf(stored) >= 0 ? stored : "system";
    } catch (_) {
      return "system";
    }
  }

  function writeMode(mode) {
    try {
      window.localStorage.setItem(KEY, mode);
    } catch (_) {
      // Storage may be blocked; the choice then lasts for this page view only.
    }
  }

  function applyMode(mode) {
    var prefersDark = window.matchMedia("(prefers-color-scheme: dark)").matches;
    var dark = mode === "dark" || (mode === "system" && prefersDark);
    document.documentElement.classList.toggle("dark", dark);
    var label = document.querySelector("[data-theme-label]");
    if (label) {
      label.textContent = mode;
    }
  }

  applyMode(readMode());

  window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", function () {
    applyMode(readMode());
  });

  document.addEventListener("DOMContentLoaded", function () {
    applyMode(readMode());
    var toggle = document.querySelector("[data-theme-toggle]");
    if (!toggle) {
      return;
    }
    toggle.addEventListener("click", function () {
      var next = MODES[(MODES.indexOf(readMode()) + 1) % MODES.length];
      writeMode(next);
      applyMode(next);
    });
  });
})();
