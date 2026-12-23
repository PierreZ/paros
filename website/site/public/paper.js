// The player of the paper walkthroughs (/paxos/papers/<paper>/<topic>/).
//
// A scene (src/papers/<paper>/<scene>.ts) is a drawing of an idea of the
// paper, one step at a time. It is not a run of paros-consensus, and each
// player says so. The page holds the drawing of every step, made at build
// time (`frames` in src/lib/papers.mjs, inlined as #paper-scenes), so this
// script only shows it: no protocol logic and no op is read here.
//
// `<div data-scene="<name>">` becomes the player: the actors on a grid of
// HTML boxes (the text keeps its size on a phone), the groups as titled
// frames, and the messages as wires of an SVG on top. In a step its messages
// fly together, a lost one stops half-way with ✕, then the boxes change. The
// wires of the step stay until the next one.
//
// Controls: Play or Pause, Back, Next, Restart. The left and right arrow keys
// move one step, and Space on the panel is Play. Nothing moves before the
// reader presses Play or Next, a hidden page stops the player, one player
// plays at a time, and with reduced motion there is no Play and each step
// appears complete. The address ?speed=8 plays 8 times as fast (the smoke
// test); it never starts the player.
(function () {
  var data = document.getElementById("paper-scenes");
  if (!data) return;
  data = JSON.parse(data.textContent);
  var SVG = "http://www.w3.org/2000/svg";
  var MOVE = 1100;     // ms for the messages of a step to cross
  var SETTLE = 250;    // ms of a step with no message
  var SAME = 900;      // ms of rest after a step that keeps its caption
  var reduced = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  var speed = parseFloat(new URLSearchParams(window.location.search).get("speed"));
  if (!(speed > 0)) speed = 1;
  var players = [];

  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text != null) e.textContent = text;
    return e;
  }
  function svg(tag, attrs, text) {
    var e = document.createElementNS(SVG, tag);
    Object.keys(attrs).forEach(function (k) { e.setAttribute(k, attrs[k]); });
    if (text != null) e.textContent = text;
    return e;
  }
  // The time to read a caption, as in the story (public/story.js).
  function readMs(text) {
    var n = (text || "").split(/\s+/).filter(Boolean).length;
    return Math.min(9000, Math.max(2200, 330 * n));
  }
  // Text with `code` in backticks.
  function rich(box, text) {
    box.textContent = "";
    text.split("`").forEach(function (part, k) {
      if (part) box.appendChild(k % 2 ? el("code", null, part) : document.createTextNode(part));
    });
  }

  function player(mount, scene) {
    var panel = el("section", "panel paper-scene");
    panel.setAttribute("aria-label", "Drawing: " + scene.title);
    panel.tabIndex = -1;
    var head = el("div", "panel-head label");
    head.appendChild(el("span", "title", scene.title));
    var counter = el("span", "meta tnum");
    head.appendChild(counter);
    panel.appendChild(head);
    panel.appendChild(el("p", "paper-note", "A drawing of the paper, not a run of paros"));

    // Bottom to top: the frames of the groups, the wires, the boxes, the
    // arrow heads and the labels.
    var stage = el("div", "paper-stage");
    stage.setAttribute("role", "img");
    stage.setAttribute("aria-label", scene.title + ". The text below the drawing tells each step.");
    var frames = el("div", "paper-layer");
    var wires = svg("svg", { class: "paper-layer" });
    var grid = el("div", "paper-grid");
    grid.style.gridTemplateColumns = "repeat(" + scene.grid[0] + ", minmax(0, 1fr))";
    var heads = svg("svg", { class: "paper-layer" });
    var labels = el("div", "paper-layer");
    [frames, wires, grid, heads, labels].forEach(function (x) { stage.appendChild(x); });
    panel.appendChild(stage);

    var boxes = {};
    scene.actors.forEach(function (a) {
      var b = el("div", "paper-actor " + a.kind);
      b.dataset.actor = a.id;
      b.style.gridColumn = a.at[0] + 1;
      b.style.gridRow = a.at[1] + 1;
      grid.appendChild(b);
      boxes[a.id] = b;
    });
    var groupBoxes = {};
    scene.groups.forEach(function (g) {
      var b = el("div", "paper-group");
      b.dataset.group = g.id;
      b.appendChild(el("span", "paper-group-title"));
      frames.appendChild(b);
      groupBoxes[g.id] = b;
    });

    // The key: the kinds and the marks that this scene uses.
    var key = el("p", "paper-key");
    function entry(sign, cls, name) {
      var e = el("span");
      e.appendChild(el("span", cls, sign));
      e.appendChild(document.createTextNode(" " + name));
      key.appendChild(e);
    }
    Object.keys(data.kinds).forEach(function (k) {
      if (scene.actors.some(function (a) { return a.kind === k; })) entry(data.kinds[k], "paper-tag", k.replace("-", " "));
    });
    Object.keys(data.states).forEach(function (s) {
      var used = scene.steps.some(function (step) {
        return Object.keys(step.state.marks).some(function (id) { return step.state.marks[id] === s; });
      });
      if (used && data.states[s]) entry(data.states[s], "paper-mark " + s, s);
    });
    if (scene.steps.some(function (step) { return step.msgs.some(function (m) { return m.lost; }); })) entry("✕", "paper-mark lost", "lost message");
    panel.appendChild(key);

    var says = el("p", "paper-says");
    says.setAttribute("aria-live", "polite");
    panel.appendChild(says);
    var controls = el("div", "paper-controls");
    function button(cls, text, fn) {
      var b = el("button", cls, text);
      b.type = "button";
      b.addEventListener("click", fn);
      controls.appendChild(b);
      return b;
    }
    var playBtn = button("btn primary paper-play", "Play", function () { if (playing) stop(); else play(); });
    var backBtn = button("btn", "Back", function () { stop(); go(at - 1, false); });
    var nextBtn = button("btn", "Next", function () { stop(); go(at + 1, true); });
    var againBtn = button("btn", "Restart", restart);
    playBtn.hidden = reduced;
    panel.appendChild(controls);
    mount.textContent = "";
    mount.appendChild(panel);

    var FIRST = reduced ? 0 : -1;  // -1: the drawing before the first step
    var HINT = "Press Play, or press Next for one step at a time.";
    var last = scene.steps.length - 1;
    var at = FIRST;
    var playing = false;
    var moving = false;
    var timer = null;
    var token = 0;
    var width = 0;

    // ---- the drawing ----

    function fill(a, st) {
      var b = boxes[a.id], mark = st.marks[a.id] || "idle";
      b.textContent = "";
      b.className = "paper-actor " + a.kind + " " + mark;
      b.style.visibility = st.hidden[a.id] ? "hidden" : "";
      var name = el("div", "paper-name");
      name.appendChild(el("span", "paper-tag", data.kinds[a.kind]));
      name.appendChild(el("span", "paper-label", a.label));
      if (data.states[mark]) name.appendChild(el("span", "paper-mark " + mark, data.states[mark]));
      b.appendChild(name);
      (st.lines[a.id] || []).forEach(function (line) { b.appendChild(el("div", "paper-line", line)); });
      if (st.slots[a.id]) {
        var row = el("div", "paper-slots");
        st.slots[a.id].forEach(function (c) { row.appendChild(el("span", "paper-slot " + (c.state || ""), c.label || "\u00a0")); });
        b.appendChild(row);
      }
    }
    function stateAt(n) { return n < 0 ? scene.start : scene.steps[n].state; }

    // The boxes and the frames of a drawing. `before`: the boxes that differ
    // from that drawing are marked as changed.
    function draw(st, before) {
      scene.actors.forEach(function (a) {
        var old = boxes[a.id].textContent;
        fill(a, st);
        if (before) boxes[a.id].classList.toggle("changed", old !== boxes[a.id].textContent);
      });
      scene.groups.forEach(function (g) {
        var b = groupBoxes[g.id], mark = st.marks[g.id] || "idle";
        b.className = "paper-group " + mark + (g.column ? " column" : "");
        b.style.visibility = st.hidden[g.id] ? "hidden" : "";
        var t = b.firstChild;
        t.textContent = st.titles[g.id] || g.title;
        if (data.states[mark]) t.appendChild(el("span", "paper-mark " + mark, " " + data.states[mark]));
      });
    }

    function rect(b) {
      return { l: b.offsetLeft, t: b.offsetTop, r: b.offsetLeft + b.offsetWidth, b: b.offsetTop + b.offsetHeight,
        x: b.offsetLeft + b.offsetWidth / 2, y: b.offsetTop + b.offsetHeight / 2 };
    }

    // Each box and the caption keep the height of their fullest step, so the
    // drawing and the buttons do not move from one step to the next.
    function layout() {
      width = stage.clientWidth;
      if (!width) return;
      scene.actors.forEach(function (a) { boxes[a.id].style.minHeight = ""; });
      grid.style.alignItems = "start";
      var tall = {};
      for (var k = -1; k <= last; k++) {
        draw(stateAt(k));
        scene.actors.forEach(function (a) { tall[a.id] = Math.max(tall[a.id] || 0, boxes[a.id].offsetHeight); });
      }
      grid.style.alignItems = "";
      scene.actors.forEach(function (a) { boxes[a.id].style.minHeight = tall[a.id] + "px"; });
      // The caption is measured on a copy: the live region says nothing.
      var probe = el("p", "paper-says");
      panel.insertBefore(probe, says);
      says.style.minHeight = "";
      var high = 0;
      scene.steps.concat({ say: HINT }).forEach(function (step) { rich(probe, step.say); high = Math.max(high, probe.offsetHeight); });
      panel.removeChild(probe);
      says.style.minHeight = high + "px";
      // The frame of a group, around its boxes. A group of one column has its
      // title under it, so it never meets the title of a row.
      scene.groups.forEach(function (g) {
        var all = g.members.map(function (m) { return rect(boxes[m]); });
        var l = Math.min.apply(null, all.map(function (r) { return r.l; })), r = Math.max.apply(null, all.map(function (x) { return x.r; }));
        var t = Math.min.apply(null, all.map(function (x) { return x.t; })), b = Math.max.apply(null, all.map(function (x) { return x.b; }));
        g.column = all.length > 1 && all.every(function (x) { return x.l === all[0].l; });
        var px = g.column ? 3 : 5, pt = g.column ? 4 : 11, pb = g.column ? 11 : 5;
        var s = groupBoxes[g.id].style;
        s.left = l - px + "px"; s.top = t - pt + "px"; s.width = r - l + 2 * px + "px"; s.height = b - t + pt + pb + "px";
      });
    }

    // ---- the wires ----

    // Where the line from the middle of box `r` to point `c` leaves the box.
    function edge(r, c) {
      var dx = c.x - r.x, dy = c.y - r.y;
      var k = Math.min(dx ? (r.r - r.x + 2) / Math.abs(dx) : Infinity, dy ? (r.b - r.y + 2) / Math.abs(dy) : Infinity, 1);
      return { x: r.x + dx * k, y: r.y + dy * k };
    }
    function point(q, t) {
      var s = 1 - t;
      return { x: s * s * q.p0.x + 2 * s * t * q.c.x + t * t * q.p2.x, y: s * s * q.p0.y + 2 * s * t * q.c.y + t * t * q.p2.y,
        angle: Math.atan2(s * (q.c.y - q.p0.y) + t * (q.p2.y - q.c.y), s * (q.c.x - q.p0.x) + t * (q.p2.x - q.c.x)) * 180 / Math.PI };
    }
    // The path of a message: between two rows a gentle arc to the right of
    // its direction, bent more when it would cross another box; in one row an
    // arc over the boxes (to the right) or under them (to the left).
    function curve(m, visible) {
      var a = rect(boxes[m.from]), b = rect(boxes[m.to]);
      if (a.t === b.t) {
        var dir = b.x > a.x ? 1 : -1;
        var y0 = dir > 0 ? a.t - 2 : a.b + 2, y2 = dir > 0 ? b.t - 2 : b.b + 2;
        var peak = dir > 0 ? Math.min(y0, y2) - 34 : Math.max(y0, y2) + 34;
        return { p0: { x: a.x, y: y0 }, c: { x: (a.x + b.x) / 2, y: peak }, p2: { x: b.x, y: y2 } };
      }
      var dx = b.x - a.x, dy = b.y - a.y, len = Math.sqrt(dx * dx + dy * dy);
      var best = null, cost = Infinity;
      [8, -8, 40, -40, 80, -80, 130, -130].forEach(function (bend) {
        var c = { x: (a.x + b.x) / 2 - dy / len * bend, y: (a.y + b.y) / 2 + dx / len * bend };
        var q = { p0: edge(a, c), c: c, p2: edge(b, c) };
        var n = Math.abs(bend) / 100;
        for (var k = 1; k < 20; k++) {
          var p = point(q, k / 20);
          if (p.x < 4 || p.x > width - 4) n += 2;
          visible.forEach(function (v) {
            if (v.id !== m.from && v.id !== m.to && p.x > v.l - 2 && p.x < v.r + 2 && p.y > v.t - 2 && p.y < v.b + 2) n += 1;
          });
        }
        if (n < cost) { cost = n; best = q; }
      });
      return best;
    }
    function overlap(a, b) {
      return Math.max(0, Math.min(a.r, b.r) - Math.max(a.l, b.l)) * Math.max(0, Math.min(a.b, b.b) - Math.max(a.t, b.t));
    }

    var flights = [];
    function clearWires() { wires.textContent = heads.textContent = labels.textContent = ""; flights = []; }

    // The wires of step `n`, with the messages at their senders. One label
    // stands for the messages with one text that share a sender or a receiver.
    function wire(n) {
      clearWires();
      if (n < 0 || !scene.steps[n].msgs.length) return;
      var st = stateAt(n - 1);
      var visible = scene.actors.filter(function (a) { return !st.hidden[a.id]; })
        .map(function (a) { var r = rect(boxes[a.id]); r.id = a.id; return r; });
      flights = scene.steps[n].msgs.map(function (m) {
        var q = curve(m, visible);
        wires.appendChild(svg("path", { d: "M" + q.p0.x + " " + q.p0.y + " Q" + q.c.x + " " + q.c.y + " " + q.p2.x + " " + q.p2.y, class: "paper-wire" + (m.lost ? " lost" : "") }));
        var g = svg("g", { class: "paper-msg" + (m.lost ? " lost" : "") });
        g.appendChild(svg("path", { d: "M-10 -5 L1 0 L-10 5 Z" }));
        if (m.lost) g.appendChild(svg("text", { y: 6 }, "✕"));
        heads.appendChild(g);
        return { m: m, q: q, g: g };
      });
      var bunches = [];
      ["from", "to"].forEach(function (end) {
        flights.forEach(function (f) {
          if (f.bunch) return;
          var same = flights.filter(function (o) { return !o.bunch && o.m.label === f.m.label && o.m[end] === f.m[end]; });
          if (same.length < 2 && end === "from") return;
          same.forEach(function (o) { o.bunch = true; });
          bunches.push(same);
        });
      });
      // Each label goes where it hides the least: another label, a box, or
      // the ✕ of a lost message.
      var taken = [];
      visible.forEach(function (r) { taken.push({ r: r, w: 1 }); });
      flights.forEach(function (f) {
        if (!f.m.lost) return;
        var p = point(f.q, 0.5);
        taken.push({ r: { l: p.x - 8, r: p.x + 8, t: p.y - 8, b: p.y + 8 }, w: 4 });
      });
      scene.groups.forEach(function (g) {
        if (st.hidden[g.id]) return;
        var b = groupBoxes[g.id], t = b.firstChild, l = b.offsetLeft + t.offsetLeft, top = b.offsetTop + t.offsetTop;
        taken.push({ r: { l: l, r: l + t.offsetWidth, t: top, b: top + t.offsetHeight }, w: 2 });
      });
      bunches.forEach(function (bunch) {
        var tag = el("span", "paper-msg-label", bunch[0].m.label);
        labels.appendChild(tag);
        var w = tag.offsetWidth, h = tag.offsetHeight, best = null, cost = Infinity;
        var middle = (bunch.length - 1) / 2;
        bunch.map(function (f, k) { return { f: f, d: Math.abs(k - middle) }; }).sort(function (a, b) { return a.d - b.d; }).forEach(function (x) {
          [0.5, 0.42, 0.58, 0.34, 0.66, 0.26, 0.74, 0.18, 0.82].forEach(function (t, k) {
            var p = point(x.f.q, t);
            var l = Math.max(2, Math.min(width - w - 2, p.x - w / 2));
            var top = Math.max(2, p.y - h / 2);
            var r = { l: l, r: l + w, t: top, b: top + h };
            var n = k + 3 * x.d;
            taken.forEach(function (o) { n += o.w * overlap(r, o.r); });
            if (n < cost) { cost = n; best = r; }
          });
        });
        tag.style.left = best.l + "px";
        tag.style.top = best.t + "px";
        taken.push({ r: best, w: 4 });
      });
    }
    // The messages at `t` of their way, from 0 to 1. A lost one stops half-way.
    function fly(t) {
      flights.forEach(function (f) {
        var p = point(f.q, f.m.lost ? t / 2 : t);
        var stopped = f.m.lost && t === 1;
        f.g.classList.toggle("stopped", stopped);
        f.g.setAttribute("transform", "translate(" + p.x + " " + p.y + ")" + (stopped ? "" : " rotate(" + p.angle + ")"));
      });
    }

    // Step `n` at its end.
    function still(n) {
      moving = false;
      draw(stateAt(n - 1));
      draw(stateAt(n), n >= 0);
      wire(n);
      fly(1);
    }

    // ---- the player ----

    function words() {
      counter.textContent = (at + 1) + " / " + (last + 1);
      var say = at < 0 ? HINT : scene.steps[at].say;
      if (says.dataset.say !== say) { says.dataset.say = say; rich(says, say); }
      backBtn.disabled = at <= 0;
      nextBtn.disabled = at === last;
      againBtn.disabled = at === FIRST;
      // A disabled button drops the keys, so the panel takes the focus.
      if (document.activeElement && document.activeElement.disabled && panel.contains(document.activeElement)) panel.focus({ preventScroll: true });
    }
    function setPlaying(on) {
      playing = on;
      clearTimeout(timer);
      playBtn.textContent = on ? "Pause" : "Play";
    }
    // A step on its way still goes to its end.
    function stop() { if (playing) setPlaying(false); }
    function play() {
      if (reduced) return;
      players.forEach(function (p) { p.stop(); });
      setPlaying(true);
      if (!moving) go(at === last ? 0 : at + 1, true);
    }
    // A step is complete: when playing, the next one follows.
    function rest() {
      clearTimeout(timer);
      if (!playing) return;
      if (at === last) { setPlaying(false); return; }
      var same = scene.steps[at + 1].say === scene.steps[at].say;
      timer = setTimeout(function () { if (playing) go(at + 1, true); }, (same ? SAME : readMs(scene.steps[at].say)) / speed);
    }
    function go(n, animate) {
      at = Math.max(FIRST, Math.min(last, n));
      var mine = ++token;
      words();
      if (!animate || reduced || at < 0) { still(at); rest(); return; }
      draw(stateAt(at - 1));
      wire(at);
      fly(0);
      moving = true;
      var begin = null, ms = (flights.length ? MOVE : SETTLE) / speed;
      requestAnimationFrame(function frame(now) {
        if (mine !== token) return;
        if (begin === null) begin = now;
        var t = Math.min(1, (now - begin) / ms);
        fly(t < 0.5 ? 2 * t * t : 1 - 2 * (1 - t) * (1 - t));
        if (t < 1) { requestAnimationFrame(frame); return; }
        still(at);
        rest();
      });
    }
    function restart() { stop(); go(FIRST, false); }

    panel.addEventListener("keydown", function (e) {
      if (e.altKey || e.ctrlKey || e.metaKey) return;
      if (e.key === " " && !reduced && e.target === panel) { playBtn.click(); e.preventDefault(); }
      else if (e.key === "ArrowRight") { nextBtn.click(); e.preventDefault(); }
      else if (e.key === "ArrowLeft") { backBtn.click(); e.preventDefault(); }
    });

    // A new width, or the font that arrives: measure and draw again.
    function again() { layout(); token++; still(at); rest(); }
    layout();
    go(FIRST, false);
    if (window.ResizeObserver) new ResizeObserver(function () { if (stage.clientWidth !== width) again(); }).observe(stage);
    if (document.fonts) document.fonts.ready.then(again);
    players.push({ stop: stop });
  }

  document.querySelectorAll("[data-scene]").forEach(function (mount) {
    var scene = data.scenes[mount.dataset.scene];
    if (scene) player(mount, scene);
  });
  document.addEventListener("visibilitychange", function () {
    if (document.hidden) players.forEach(function (p) { p.stop(); });
  });
})();
