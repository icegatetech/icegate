// Copy buttons: a click on an element carrying `data-copy` puts that value on the clipboard.
// Delegated from the document, so buttons htmx swaps in work without being bound again.
//
// The Clipboard API exists only in a secure context (HTTPS or localhost). A console reached
// over plain HTTP inside a cluster is not one, so there the value is copied by selecting it in
// a detached text area and running the `copy` command, after which focus returns to the button.
(function () {
  var COPIED_FOR_MS = 1500;

  function copyBySelection(value) {
    var focused = document.activeElement;
    var area = document.createElement("textarea");
    area.value = value;
    area.setAttribute("readonly", "");
    area.style.position = "fixed";
    area.style.opacity = "0";
    document.body.appendChild(area);
    area.select();
    var copied = false;
    try {
      copied = document.execCommand("copy");
    } catch (_) {
      copied = false;
    }
    document.body.removeChild(area);
    if (focused && typeof focused.focus === "function") {
      focused.focus();
    }
    return copied;
  }

  function copy(value) {
    if (window.isSecureContext && navigator.clipboard) {
      return navigator.clipboard.writeText(value).then(
        function () {
          return true;
        },
        function () {
          return copyBySelection(value);
        }
      );
    }
    return Promise.resolve(copyBySelection(value));
  }

  // The status region is cleared first and filled on the next tick, so a second copy in a row
  // is announced again.
  function announce(text) {
    var status = document.getElementById("copy-status");
    if (!status) {
      return;
    }
    status.textContent = "";
    window.setTimeout(function () {
      status.textContent = text;
    }, 50);
  }

  var timers = new WeakMap();

  document.addEventListener("click", function (event) {
    var button = event.target.closest("[data-copy]");
    if (!button) {
      return;
    }
    copy(button.getAttribute("data-copy")).then(function (copied) {
      if (!copied) {
        announce("Copying is not available in this browser");
        return;
      }
      button.setAttribute("data-copied", "");
      announce("Copied");
      window.clearTimeout(timers.get(button));
      timers.set(
        button,
        window.setTimeout(function () {
          button.removeAttribute("data-copied");
        }, COPIED_FOR_MS)
      );
    });
  });
})();
