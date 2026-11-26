// Ordered page picker + gentle partial refresh for the sender dashboard.
(function () {
  "use strict";

  var input = document.getElementById("page-ids-input");
  var picker = document.getElementById("page-picker");
  var pickedLabel = document.getElementById("picked-order");
  var picked = [];

  function syncFromInput() {
    if (!input) return;
    picked = input.value
      .split(/[,\s，、;；]+/)
      .filter(Boolean)
      .map(function (x) { return parseInt(x, 10); })
      .filter(function (x) { return !Number.isNaN(x); })
      .slice(0, 4);
    render();
  }

  function render() {
    if (picker) {
      Array.prototype.forEach.call(picker.querySelectorAll(".page-pick"), function (btn) {
        var pid = parseInt(btn.dataset.pid, 10);
        var idx = picked.indexOf(pid);
        btn.classList.toggle("selected", idx !== -1);
        btn.textContent = idx !== -1 ? (idx + 1) + "·P" + String(pid).padStart(2, "0")
                                     : "P" + String(pid).padStart(2, "0");
      });
    }
    if (pickedLabel) {
      pickedLabel.innerHTML = picked.length
        ? "发送顺序：<b>" + picked.map(function (p) { return "P" + String(p).padStart(2, "0"); }).join(" → ") + "</b>"
        : "尚未点选；可直接在输入框填写。";
    }
    if (input && document.activeElement !== input) {
      input.value = picked.join(", ");
    }
  }

  if (picker) {
    picker.addEventListener("click", function (ev) {
      var btn = ev.target.closest(".page-pick");
      if (!btn) return;
      var pid = parseInt(btn.dataset.pid, 10);
      var idx = picked.indexOf(pid);
      if (idx !== -1) {
        picked.splice(idx, 1);
      } else {
        if (picked.length >= 4) {
          picked.shift(); // keep max 4; earliest drops off
        }
        picked.push(pid);
      }
      render();
    });
  }
  if (input) {
    input.addEventListener("input", syncFromInput);
    syncFromInput();
  }

  // Partial live refresh.  Skip while the operator is interacting with a
  // control inside the dynamic region so typed text / selections are not lost.
  var root = document.getElementById("fragment-root");
  function interacting() {
    var el = document.activeElement;
    if (el && root && root.contains(el) &&
        /^(INPUT|TEXTAREA|SELECT|BUTTON)$/.test(el.tagName)) {
      return true;
    }
    return false;
  }

  async function poll() {
    if (document.hidden || interacting()) return;
    try {
      var resp = await fetch("/ui/fragment", {headers: {"X-Requested-With": "fetch"}});
      if (!resp.ok) return;
      var html = await resp.text();
      var doc = new DOMParser().parseFromString(html, "text/html");
      var next = doc.getElementById("fragment-root");
      var cur = document.getElementById("fragment-root");
      if (next && cur) cur.replaceWith(document.importNode(next, true));
    } catch (_e) {
      /* transient: keep old DOM and retry on next interval */
    }
  }
  window.setInterval(poll, 2500);
})();
