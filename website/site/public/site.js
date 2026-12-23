// Small helpers for every page (#810 (website redo 1/4)): a copy button on
// code blocks, and the keyboard focus of the live widgets. The theme switch
// and the phone menu are in shared/theme.js.
(function () {
  document.querySelectorAll("pre.astro-code").forEach(function (pre) {
    var b = document.createElement("button");
    b.type = "button";
    b.className = "copy label";
    b.textContent = "Copy";
    b.addEventListener("click", function () {
      navigator.clipboard.writeText(pre.innerText).then(
        function () { b.textContent = "Copied"; setTimeout(function () { b.textContent = "Copy"; }, 1200); },
        function () { b.textContent = "Failed"; }
      );
    });
    var wrap = document.createElement("div");
    wrap.className = "codewrap";
    pre.parentNode.insertBefore(wrap, pre);
    wrap.appendChild(pre);
    wrap.appendChild(b);
  });
})();

// A live widget draws its buttons again after each press, and the pressed one
// can be gone. `keepFocus(root)` then moves the keyboard focus to the button
// that does the same: the one with the same text ("Drop" of the next message
// after a "Drop"), or, when its text changed and the widget has as many buttons
// as before, the one at the same place. When there is none, or it is disabled,
// the widget itself takes the focus, so a second press never does another
// action. The focus goes back to the button once it is enabled again.
window.keepFocus = function (root) {
  function buttons() { return Array.from(root.querySelectorAll("button")); }
  function shown(b) { return b.offsetParent !== null; }
  function named(b) { return b.textContent; }
  root.tabIndex = -1;
  var wait = null;
  function stop() {
    if (wait) wait.disconnect();
    wait = null;
  }
  document.addEventListener("pointerdown", stop, true);
  root.addEventListener("click", function () {
    var list = buttons();
    var pressed = document.activeElement;
    var at = list.indexOf(pressed);
    if (at < 0) return;
    var name = named(pressed);
    var nth = list.filter(function (b) { return named(b) === name; }).indexOf(pressed);
    function same() {
      if (root.contains(pressed)) return pressed;
      var now = buttons();
      return now.filter(function (b) { return named(b) === name; })[nth] ||
        (now.length === list.length && now[at].classList[0] === pressed.classList[0] ? now[at] : null);
    }
    // Whether the focus is still the one of this press: false once the reader
    // took it to another place.
    function restore() {
      var on = document.activeElement;
      var b = same();
      if (on && on !== document.body && on !== root && on !== pressed && on !== b) return false;
      var to = b && !b.disabled && shown(b) ? b : root;
      if (on !== to) to.focus({ preventScroll: true });
      return true;
    }
    stop();
    // After the handlers of this press, and after each later change: a move
    // that is drawn step by step disables its button only at the end.
    setTimeout(function () {
      if (!restore()) return;
      wait = new MutationObserver(function () { if (!restore()) stop(); });
      wait.observe(root, { childList: true, subtree: true, attributes: true, attributeFilter: ["disabled", "hidden"] });
    }, 0);
  }, true);
};
