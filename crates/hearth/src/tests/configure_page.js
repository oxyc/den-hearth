// Runs den_configure.html's own script against a minimal DOM, for den.rs's page tests.
//
// stdin: the served page. argv[2]: a scenario, JSON `{saved?, token?, sources?}`: `saved` is what the browser's tab
// storage holds (a remembered form), `token` and `sources` are typed in after the page has loaded. Prints JSON
// `{sources, scout, error}`: the addon box as the page left it before typing, the `scout` member collectScout
// built, and the error it said.
"use strict";
const vm = require("vm");

const page = require("fs").readFileSync(0, "utf8");
const scenario = JSON.parse(process.argv[2] || "{}");

const elements = {};
function element(id) {
  if (!elements[id]) {
    elements[id] = {
      id, value: "", checked: false, open: false, hidden: false, disabled: false, textContent: "", innerHTML: "",
      className: "", style: {}, tagName: "DIV", parentElement: null, options: [{ text: "TorBox" }], selectedIndex: 0,
      classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
      addEventListener() {}, setAttribute() {}, removeAttribute() {}, focus() {}, select() {}, setSelectionRange() {},
      appendChild() {}, querySelectorAll() { return []; },
    };
  }
  return elements[id];
}
// The form's initial state, as the markup sets it.
element("service").value = "torbox";
element("useDefaults").checked = true;
element("excludeCam").checked = true;

const context = {
  document: {
    getElementById: element, querySelectorAll: () => [], querySelector: () => null, createElement: () => element("_new"),
    addEventListener() {}, body: element("body"), title: "",
  },
  location: { pathname: "/den/configure", origin: "https://node.example" },
  fetch: () => new Promise(() => {}),
  sessionStorage: {
    getItem: () => (scenario.saved === undefined ? null : JSON.stringify(scenario.saved)), setItem() {}, removeItem() {},
  },
  navigator: { clipboard: { writeText: () => Promise.resolve() } },
  crypto: require("crypto").webcrypto,
  btoa: (s) => Buffer.from(s, "binary").toString("base64"),
  console, setTimeout, clearTimeout, Promise, JSON, Uint8Array, Array, Object, String, Math, Date, RegExp, Error,
  encodeURIComponent, unescape, parseInt, isNaN,
};
context.window = context;
vm.createContext(context);

// The page's own scripts, without the DenSeal bundle (it seals; these tests read what would be sealed).
const scripts = [...page.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]).filter((s) => !s.includes("function denSeal("));
for (const script of scripts) vm.runInContext(script, context);

const sources = element("sources").value;
if (scenario.token !== undefined) element("token").value = scenario.token;
if (scenario.sources !== undefined) element("sources").value = scenario.sources;
const err = { textContent: "" };
const scout = vm.runInContext("collectScout", context)(err);
process.stdout.write(JSON.stringify({ sources, scout: scout === undefined ? "undefined" : scout, error: err.textContent }));
