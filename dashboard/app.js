"use strict";

// Upper limit of each band in the Indian air quality index.
const BANDS = [
  ["Good", 50], ["Satisfactory", 100], ["Moderate", 200],
  ["Poor", 300], ["Very poor", 400], ["Severe", 500],
];
const POLLUTANTS = { pm25: "PM2.5", pm10: "PM10", no2: "NO₂", so2: "SO₂", o3: "Ozone" };
const STEPS = {
  ingest_air_quality: "Collect readings", ingest_weather: "Collect weather",
  check_coverage: "Check coverage", dbt_staging: "Clean", dbt_intermediate: "Check and combine",
  dbt_marts: "Build final tables", export_dashboard: "Publish",
};
const RUN_STATUS = {
  success: ["good", "Success"], partial: ["warning", "Published without some sources"],
  unfinished: ["warning", "Unfinished"], failed: ["critical", "Failed"],
};

const $ = (id) => document.getElementById(id);
const number = (n, digits = 0) =>
  n == null ? "–" : n.toLocaleString("en", { minimumFractionDigits: digits, maximumFractionDigits: digits });
const compact = (n) => n.toLocaleString("en", { notation: "compact", maximumFractionDigits: 1 });
const day = (iso, options = { day: "numeric", month: "short" }) =>
  new Date(`${iso}T00:00:00Z`).toLocaleDateString("en-GB", { ...options, timeZone: "UTC" });
const moment = (iso) =>
  new Date(iso).toLocaleString("en-GB", { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", timeZone: "Asia/Kolkata" });
const band = (aqi) => BANDS.findIndex(([, top]) => aqi <= top);

function element(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  node.append(...children);
  return node;
}

function shape(parent, tag, attributes = {}, text) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  if (text != null) node.textContent = text;
  parent.append(node);
  return node;
}

function canvas(id, width, height, label) {
  $(id).replaceChildren();
  return shape($(id), "svg", { width, height, viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": label });
}

function table(id, columns, rows, empty = "Nothing yet.") {
  const cell = (tag, column, content) => {
    const node = element(tag, column.class ? { class: column.class } : {});
    node.append(content ?? "–");
    return node;
  };
  const head = element("thead", {}, element("tr", {}, ...columns.map((c) => cell("th", c, c.name))));
  const body = rows.map((row) => element("tr", {}, ...columns.map((c) => cell("td", c, c.value(row)))));
  if (!body.length) body.push(element("tr", {}, element("td", { colspan: columns.length }, empty)));
  $(id).replaceChildren(head, element("tbody", {}, ...body));
}

function showTip(x, y, title, lines) {
  const tip = $("tip");
  tip.replaceChildren(element("strong", {}, title), ...lines.map((line) => element("span", {}, line)));
  tip.hidden = false;
  const box = tip.getBoundingClientRect();
  tip.style.left = `${Math.max(8, Math.min(x + 14, innerWidth - box.width - 8))}px`;
  tip.style.top = `${y + 14 + box.height > innerHeight ? y - box.height - 10 : y + 14}px`;
}
const hideTip = () => { $("tip").hidden = true; };

// Let a pointer or the arrow keys step through a plot's items. `find` turns a position in
// the SVG into an index, `mark` highlights an item and returns its place and tooltip.
function explore(svg, count, find, mark, clear, stride = 1) {
  let current = -1;
  const show = (index, pointer) => {
    if (index < 0 || index >= count) return leave();
    current = index;
    const spot = mark(index);
    const box = svg.getBoundingClientRect();
    showTip(pointer?.clientX ?? box.left + spot.x, pointer?.clientY ?? box.top + spot.y, spot.title, spot.lines);
  };
  const leave = () => { hideTip(); clear(); };
  svg.setAttribute("tabindex", "0");
  svg.addEventListener("pointermove", (event) => {
    const box = svg.getBoundingClientRect();
    show(find(event.clientX - box.left, event.clientY - box.top), event);
  });
  svg.addEventListener("pointerleave", leave);
  svg.addEventListener("blur", leave);
  svg.addEventListener("keydown", (event) => {
    const move = { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -stride, ArrowDown: stride }[event.key];
    if (!move) return;
    event.preventDefault();
    show(current < 0 ? 0 : Math.max(0, Math.min(count - 1, current + move)));
  });
}

function ticks(max, count = 5) {
  const raw = max / count;
  const power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * power).find((s) => s >= raw);
  return Array.from({ length: Math.ceil(max / step) + 1 }, (_, i) => i * step);
}

function start(data, live) {
  const cityName = Object.fromEntries(data.cities.map((c) => [c.id, c.name]));
  const byCity = Map.groupBy
    ? Map.groupBy(data.city_days, (d) => d.city)
    : data.city_days.reduce((m, d) => m.set(d.city, [...(m.get(d.city) ?? []), d]), new Map());
  const mean = (rows) => rows.reduce((sum, d) => sum + d.aqi, 0) / rows.length;
  const ranked = [...byCity.keys()].sort((a, b) => mean(byCity.get(b)) - mean(byCity.get(a)));

  const allDates = [];
  for (let t = Date.parse(data.first_date); t <= Date.parse(data.last_date); t += 864e5) {
    allDates.push(new Date(t).toISOString().slice(0, 10));
  }
  const state = { city: ranked[0], days: 0 };
  const dates = () => (state.days ? allDates.slice(-state.days) : allDates);
  const eventOn = (date) => data.events.find((e) => e.date === date)?.name;

  function describe(d) {
    const lines = [`${BANDS[band(d.aqi)][0]}, led by ${POLLUTANTS[d.main]}`];
    if (d.pm25 != null) lines.push(`PM2.5 ${number(d.pm25)} µg/m³`);
    if (d.rain != null) lines.push(`Rain ${number(d.rain, 1)} mm, wind ${number(d.wind, 1)} m/s`);
    return lines;
  }

  function heatmap() {
    const shown = dates();
    const left = 150, top = 22, row = 24;
    const step = Math.max(8, Math.min(24, ($("heatmap").clientWidth - left) / shown.length));
    const height = top + ranked.length * row;
    const svg = canvas("heatmap", left + step * shown.length, height, "Air quality index by city and day");
    shown.forEach((date, i) => {
      if (date.endsWith("-01") || (i === 0 && Number(date.slice(8)) < 24)) {
        shape(svg, "text", { x: left + i * step, y: 12 }, day(date));
      }
    });
    const cells = new Map();
    ranked.forEach((city, r) => {
      const y = top + r * row;
      const label = shape(svg, "text", { x: 0, y: y + 16, class: `row-label${city === state.city ? " strong" : ""}` }, cityName[city]);
      label.addEventListener("click", () => choose(city));
      const values = new Map(byCity.get(city).map((d) => [d.date, d]));
      shown.forEach((date, i) => {
        const d = values.get(date);
        const node = shape(svg, "rect", {
          x: left + i * step + 1, y: y + 1, width: step - 2, height: row - 2, rx: 2,
          fill: d ? `var(--s${band(d.aqi)})` : "var(--none)",
        });
        cells.set(r * shown.length + i, { node, d, city, date });
      });
    });
    let lit;
    const clear = () => { lit?.removeAttribute("stroke"); };
    explore(svg, cells.size,
      (x, y) => {
        const i = Math.floor((x - left) / step), r = Math.floor((y - top) / row);
        return i < 0 || r < 0 || i >= shown.length || r >= ranked.length ? -1 : r * shown.length + i;
      },
      (index) => {
        clear();
        const { node, d, city, date } = cells.get(index);
        lit = node;
        node.setAttribute("stroke", "var(--ink)");
        return {
          x: Number(node.getAttribute("x")), y: Number(node.getAttribute("y")) + row,
          title: d ? `AQI ${d.aqi}` : "Not enough data",
          lines: [`${cityName[city]}, ${day(date)}${eventOn(date) ? ` (${eventOn(date)})` : ""}`, ...(d ? describe(d) : [])],
        };
      }, clear, shown.length);
    svg.addEventListener("click", (event) => {
      const r = Math.floor((event.clientY - svg.getBoundingClientRect().top - top) / row);
      if (ranked[r]) choose(ranked[r]);
    });
  }

  function trend() {
    const shown = dates();
    const values = new Map(byCity.get(state.city).map((d) => [d.date, d]));
    const points = shown.map((date, i) => ({ i, date, d: values.get(date) }));
    const known = points.filter((p) => p.d);
    $("trend-title").textContent = `${cityName[state.city]}: daily air quality index`;
    const poor = known.filter((p) => p.d.aqi > 200).length;
    const worst = known.reduce((a, b) => (b.d.aqi > a.d.aqi ? b : a));
    $("trend-note").textContent =
      `${poor} of ${known.length} days were poor or worse. The worst was ${day(worst.date)}, at ${worst.d.aqi}.`;

    const width = $("trend").clientWidth, height = 260;
    const left = 36, right = 14, top = 22, bottom = 24;
    const svg = canvas("trend", width, height, `Daily air quality index in ${cityName[state.city]}`);
    const scale = ticks(Math.max(100, ...known.map((p) => p.d.aqi)));
    const x = (i) => left + (i * (width - left - right)) / Math.max(1, shown.length - 1);
    const y = (v) => height - bottom - (v / scale.at(-1)) * (height - top - bottom);
    for (const t of scale) {
      shape(svg, "line", { x1: left, x2: width - right, y1: y(t), y2: y(t), stroke: t ? "var(--grid)" : "var(--axis)" });
      shape(svg, "text", { x: left - 8, y: y(t) + 4, "text-anchor": "end" }, t);
    }
    const every = Math.ceil(shown.length / Math.max(2, Math.floor(width / 110)));
    for (let i = 0; i < shown.length; i += every) {
      shape(svg, "text", { x: x(i), y: height - 6, "text-anchor": i ? "middle" : "start" }, day(shown[i]));
    }
    for (const event of data.events) {
      const i = shown.indexOf(event.date);
      if (i < 0) continue;
      shape(svg, "line", { x1: x(i), x2: x(i), y1: top - 4, y2: height - bottom, stroke: "var(--muted)", "stroke-width": 1.5, "stroke-dasharray": "6 4" });
      shape(svg, "text", { x: x(i) + 6, y: top + 2 }, event.name);
    }
    // A missing day breaks the line instead of being drawn over.
    const path = points.map((p, i) => (p.d ? `${points[i - 1]?.d ? "L" : "M"}${x(p.i)},${y(p.d.aqi)}` : "")).join("");
    shape(svg, "path", { d: path, fill: "none", stroke: "var(--series)", "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" });
    // A day between two gaps has no line to sit on, so it gets a dot.
    points.filter((p, i) => p.d && !points[i - 1]?.d && !points[i + 1]?.d).forEach((p) =>
      shape(svg, "circle", { cx: x(p.i), cy: y(p.d.aqi), r: 2.5, fill: "var(--series)" }));
    const guide = shape(svg, "line", { y1: top, y2: height - bottom, stroke: "var(--axis)", visibility: "hidden" });
    const dot = shape(svg, "circle", { r: 5, fill: "var(--series)", stroke: "var(--surface)", "stroke-width": 2, visibility: "hidden" });
    const clear = () => [guide, dot].forEach((n) => n.setAttribute("visibility", "hidden"));
    explore(svg, points.length,
      (px) => Math.max(0, Math.min(points.length - 1, Math.round(((px - left) / (width - left - right)) * (shown.length - 1)))),
      (index) => {
        const { d, date } = points[index];
        guide.setAttribute("x1", x(index)); guide.setAttribute("x2", x(index));
        guide.setAttribute("visibility", "visible");
        dot.setAttribute("visibility", d ? "visible" : "hidden");
        if (d) { dot.setAttribute("cx", x(index)); dot.setAttribute("cy", y(d.aqi)); }
        return { x: x(index), y: d ? y(d.aqi) : top, title: d ? `AQI ${d.aqi}` : "Not enough data", lines: [day(date), ...(d ? describe(d) : [])] };
      }, clear);

    table("days", [
      { name: "Day", value: (p) => day(p.date), class: "nowrap" },
      { name: "AQI", value: (p) => number(p.d.aqi), class: "num" },
      { name: "Band", value: (p) => p.d.category, class: "nowrap" },
      { name: "Led by", value: (p) => POLLUTANTS[p.d.main] },
      { name: "PM2.5 µg/m³", value: (p) => number(p.d.pm25, 1), class: "num" },
      { name: "Mixing height m", value: (p) => number(p.d.mixing_m), class: "num" },
      { name: "Rain mm", value: (p) => number(p.d.rain, 1), class: "num" },
    ], known.toReversed());
  }

  function hours() {
    const rows = data.hours.filter((h) => h.city === state.city);
    const width = $("hours").clientWidth, height = 230, left = 32, top = 12, bottom = 24;
    const svg = canvas("hours", width, height, `Mean PM2.5 by hour in ${cityName[state.city]}`);
    const scale = ticks(Math.max(...rows.map((r) => r.pm25)));
    const y = (v) => height - bottom - (v / scale.at(-1)) * (height - top - bottom);
    const slot = (width - left) / 24, bar = Math.min(24, slot - 2);
    for (const t of scale) {
      shape(svg, "line", { x1: left, x2: width, y1: y(t), y2: y(t), stroke: t ? "var(--grid)" : "var(--axis)" });
      shape(svg, "text", { x: left - 8, y: y(t) + 4, "text-anchor": "end" }, t);
    }
    const clock = (h) => `${String(h).padStart(2, "0")}:00`;
    const bars = new Map();
    for (const { hour, pm25 } of rows) {
      const x = left + hour * slot + (slot - bar) / 2, h = y(0) - y(pm25), r = Math.min(4, bar / 2, h);
      bars.set(hour, shape(svg, "path", {
        d: `M${x},${y(0)}v${r - h}q0,${-r} ${r},${-r}h${bar - 2 * r}q${r},0 ${r},${r}v${h - r}z`, fill: "var(--series)",
      }));
    }
    for (let h = 0; h < 24; h += 6) shape(svg, "text", { x: left + h * slot + slot / 2, y: height - 6, "text-anchor": "middle" }, clock(h));
    const clear = () => bars.forEach((b) => b.removeAttribute("opacity"));
    explore(svg, 24, (x) => Math.floor((x - left) / slot), (hour) => {
      clear();
      bars.forEach((b, h) => h !== hour && b.setAttribute("opacity", ".45"));
      const row = rows.find((r) => r.hour === hour);
      return { x: left + hour * slot, y: y(row?.pm25 ?? 0), title: row ? `${number(row.pm25)} µg/m³` : "No data", lines: [`${clock(hour)} to ${clock((hour + 1) % 24)}`] };
    }, clear);
    table("hours-table", [
      { name: "Hour", value: (r) => clock(r.hour) },
      { name: "PM2.5 µg/m³", value: (r) => number(r.pm25, 1), class: "num" },
    ], rows);
  }

  function scatter() {
    const points = byCity.get(state.city).filter((d) => d.pm25 != null && d.mixing_m != null);
    const r = data.cities.find((c) => c.id === state.city).r_boundary_layer;
    if (points.length < 3 || r == null) {
      $("scatter-note").textContent = "There is not enough weather data to compare yet.";
      $("scatter").replaceChildren();
      return;
    }
    const strength = Math.abs(r) >= 0.5 ? "strong" : Math.abs(r) >= 0.3 ? "moderate" : "weak";
    $("scatter-note").textContent =
      `Each dot is a day. Mixing height is how far up dust can spread. The link is ${strength} here (r = ${number(r, 2)}).`;
    const width = $("scatter").clientWidth, height = 250, left = 36, right = 8, top = 24, bottom = 40;
    const svg = canvas("scatter", width, height, `PM2.5 against mixing height in ${cityName[state.city]}`);
    const xs = ticks(Math.max(...points.map((d) => d.mixing_m))), ys = ticks(Math.max(...points.map((d) => d.pm25)));
    const x = (v) => left + (v / xs.at(-1)) * (width - left - right);
    const y = (v) => height - bottom - (v / ys.at(-1)) * (height - top - bottom);
    for (const t of ys) {
      shape(svg, "line", { x1: left, x2: width - right, y1: y(t), y2: y(t), stroke: t ? "var(--grid)" : "var(--axis)" });
      shape(svg, "text", { x: left - 8, y: y(t) + 4, "text-anchor": "end" }, t);
    }
    xs.forEach((t, i) => shape(svg, "text", { x: x(t), y: height - bottom + 16, "text-anchor": i === xs.length - 1 ? "end" : "middle" }, number(t)));
    shape(svg, "text", { x: 0, y: 12 }, "PM2.5, µg/m³");
    shape(svg, "text", { x: width - right, y: height - 6, "text-anchor": "end" }, "Mixing height, m");
    const dots = points.map((d) => shape(svg, "circle", { cx: x(d.mixing_m), cy: y(d.pm25), r: 4.5, fill: "var(--series)", stroke: "var(--surface)", "stroke-width": 1.5 }));
    let lit;
    const clear = () => { lit?.setAttribute("r", 4.5); };
    explore(svg, points.length, (px, py) => {
      let best = -1, reach = 24 ** 2;
      points.forEach((d, i) => {
        const distance = (x(d.mixing_m) - px) ** 2 + (y(d.pm25) - py) ** 2;
        if (distance < reach) { reach = distance; best = i; }
      });
      return best;
    }, (i) => {
      clear();
      lit = dots[i];
      lit.setAttribute("r", 7);
      const d = points[i];
      return { x: x(d.mixing_m), y: y(d.pm25), title: `${number(d.pm25)} µg/m³`, lines: [day(d.date), `Mixing height ${number(d.mixing_m)} m`] };
    }, clear);
  }

  function pipeline() {
    const badge = (kind, text) => element("span", { class: `status ${kind}` }, text);
    const passed = data.checks.find((c) => c.status === "pass")?.count ?? 0;
    const checks = data.checks.reduce((sum, c) => sum + c.count, 0);
    const readings = data.readings.reduce((sum, r) => sum + r.readings, 0);
    const rejected = data.readings.filter((r) => r.verdict !== "accepted");
    const setAside = rejected.reduce((sum, r) => sum + r.readings, 0);
    const tile = (label, value, note) => element("div", {}, element("dt", {}, label), element("dd", {}, value, element("small", {}, note)));
    const failedStep = (f) => {
      const step = STEPS[f.task] ?? f.task;
      if (f.entities > 1) return `${step} (${f.entities} sources)`;
      return f.entity ? `${step} (${cityName[f.entity] ?? f.entity})` : step;
    };
    const last = data.runs[0];
    $("tiles").replaceChildren(
      tile("Last run", RUN_STATUS[last.status][1], `${moment(last.started)} India time`),
      tile("Data checks passed", `${passed} of ${checks}`, "in the last run"),
      tile("Readings held", compact(readings), `from ${data.stations.length} stations`),
      tile("Readings set aside", compact(setAside), rejected.map((r) => `${r.verdict} ${number(r.readings)}`).join(", ") || "none"),
    );
    table("runs", [
      { name: "Started (India)", value: (r) => moment(r.started), class: "nowrap" },
      { name: "Result", value: (r) => badge(...RUN_STATUS[r.status]) },
      { name: "Steps", value: (r) => number(r.tasks), class: "num" },
      { name: "Retries", value: (r) => number(r.retries), class: "num" },
      { name: "New rows", value: (r) => number(r.rows_loaded), class: "num" },
      { name: "Seconds", value: (r) => number(r.seconds), class: "num" },
    ], data.runs);
    table("failures", [
      { name: "When (India)", value: (f) => moment(f.at), class: "nowrap" },
      { name: "Step", value: (f) => failedStep(f) },
      { name: "Failed attempts", value: (f) => f.attempts, class: "num" },
      { name: "Error", value: (f) => f.error, class: "wide" },
      { name: "Outcome", value: (f) => (f.recovered ? badge("good", "Recovered on retry") : badge("critical", "Did not recover in that run")), class: "nowrap" },
    ], data.failures, "No failures recorded.");
    const meter = (share) => {
      const fill = element("i");
      fill.style.width = `${share}%`;
      return element("span", { class: "meter", "aria-hidden": "true" }, fill);
    };
    table("stations", [
      { name: "Station", value: (s) => s.station, class: "nowrap" },
      { name: "City", value: (s) => s.city },
      { name: "", value: (s) => meter(s.completeness) },
      { name: "Complete", value: (s) => `${number(s.completeness, 1)}%`, class: "num" },
      { name: "Days without a file", value: (s) => number(s.missing_files), class: "num" },
      { name: "Readings set aside", value: (s) => number(s.rejected), class: "num" },
    ], data.stations);
  }

  function draw() { heatmap(); trend(); hours(); scatter(); }
  function choose(city) { state.city = city; $("city").value = city; hideTip(); draw(); }

  $("city").replaceChildren(...data.cities.filter((c) => byCity.has(c.id)).map((c) => element("option", { value: c.id }, c.name)));
  $("city").addEventListener("change", (event) => choose(event.target.value));
  $("range").addEventListener("change", (event) => { state.days = Number(event.target.value); draw(); });
  $("legend").replaceChildren(...[...BANDS.map(([name, top], i) => [`${name} (to ${top})`, `--s${i}`]), ["Not enough data", "--none"]].map(([name, color]) => {
    const swatch = element("i");
    swatch.style.background = `var(${color})`;
    return element("span", {}, swatch, name);
  }));
  const year = { day: "numeric", month: "long", year: "numeric" };
  $("freshness").textContent =
    `${live ? "" : "Sample results. "}Covers ${day(data.first_date, year)} to ${day(data.last_date, year)}. Published ${moment(data.generated_at)} India time.`;
  $("content").hidden = false;
  pipeline();
  choose(state.city);

  let width = innerWidth;
  addEventListener("resize", () => { if (innerWidth !== width) { width = innerWidth; draw(); } });
}

async function load(url) {
  const response = await fetch(url, { cache: "no-store" });
  if (!response.ok) throw new Error(`${url}: HTTP ${response.status}`);
  return response.json();
}

// A pipeline writes live/latest.json. Without one, show the sample kept in the repository.
load("live/latest.json").then((data) => start(data, true), () =>
  load("data/sample.json").then((data) => start(data, false))
).catch((error) => {
  console.error(error);
  $("freshness").textContent = "";
  $("problem").textContent = "The results could not be loaded. Run the pipeline once, then reload this page.";
  $("problem").hidden = false;
});
