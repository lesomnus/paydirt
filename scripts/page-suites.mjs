// Whether a run of payday's page-side suites is the one docs/page-suites.tsv says:
// every case passes but the ones on the list, and each of those fails.
//
// It is two things in one file, neither of which payday's files know of:
//
//   vitest run --reporter=default --reporter=<this file>
//       a reporter, which writes what each case did to $PAGE_SUITES_REPORT.
//   node scripts/page-suites.mjs <native|sandbox> <report>
//       the judge of that report. It exits 1 when a case not on the list failed,
//       when one on it passed or did not run, and when a suite did not run whole.
import { readFileSync, writeFileSync } from "node:fs";
import { basename, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const LIST = fileURLToPath(new URL("../docs/page-suites.tsv", import.meta.url));
const COLUMNS = ["server", "suite", "case", "owner", "why"];

const line = e => String(e?.message ?? e).replace(/\s+/g, " ").trim().slice(0, 300);

export default class Report {
  onTestRunEnd(modules, unhandled) {
    const suites = modules.map(m => ({
      suite: basename(m.moduleId),
      // A hook or an import that failed: its cases are then skipped and not failed.
      errors: [...m.errors(), ...[...m.children.allSuites()].flatMap(s => s.errors())].map(line),
      cases: [...m.children.allTests()].map(t => ({
        name: t.fullName,
        state: t.result().state,
        why: (t.result().errors ?? []).map(line)[0] ?? "",
      })),
    }));
    writeFileSync(process.env.PAGE_SUITES_REPORT, JSON.stringify({ suites, unhandled: unhandled.map(line) }));
  }
}

function list() {
  const [head, ...rows] = readFileSync(LIST, "utf8").trimEnd().split("\n").map(l => l.split("\t"));
  if (head.join() !== COLUMNS.join()) throw Error(`${LIST}: expected the columns ${COLUMNS.join(", ")}`);
  const seen = new Set();
  return rows.map((row, i) => {
    const key = row.slice(0, 3).join("\t");
    if (row.length !== COLUMNS.length || row.some(v => v === "") || seen.has(key)) throw Error(`${LIST}:${i + 2}: a row is five values, and a case is on it once`);
    seen.add(key);
    return Object.fromEntries(COLUMNS.map((c, j) => [c, row[j]]));
  });
}

function judge(server, file) {
  const { suites, unhandled } = JSON.parse(readFileSync(file, "utf8"));
  const expected = new Map(list().filter(r => r.server === server).map(r => [r.suite + "\t" + r.case, r]));
  const wrong = unhandled.map(e => `an error outside any case: ${e}`);
  if (suites.length === 0) wrong.push("no suite ran");
  const table = [["suite", "ran", "passed", "on the list", "skipped"]];
  for (const { suite, errors, cases } of suites) {
    const count = { passed: 0, failed: 0, skipped: 0 };
    let listed = 0;
    for (const e of errors) wrong.push(`${suite} did not run whole: ${e}`);
    for (const c of cases) {
      const key = suite + "\t" + c.name;
      const on = expected.get(key);
      count[c.state === "passed" || c.state === "failed" ? c.state : "skipped"]++;
      if (!on) {
        if (c.state === "failed") wrong.push(`failed and is not on the list:\n    ${server}\t${key}\n    ${c.why}`);
        continue;
      }
      expected.delete(key);
      if (c.state === "failed") listed++;
      else wrong.push(`${c.state === "passed" ? "passes now, so take it off the list" : "on the list and did not run"}:\n    ${server}\t${key}`);
    }
    table.push([suite, count.passed + count.failed, count.passed, listed, count.skipped]);
  }
  for (const key of expected.keys()) wrong.push(`on the list, and there is no such case:\n    ${server}\t${key}`);
  const width = table[0].map((_, i) => Math.max(...table.map(r => String(r[i]).length)));
  console.log(`payday's page-side suites against paydirt, ${server}:`);
  for (const r of table) console.log("  " + r.map((v, i) => String(v).padEnd(width[i])).join("  ").trimEnd());
  for (const w of wrong) console.error(`page-suites: ${w}`);
  if (wrong.length) console.error(`page-suites: ${wrong.length} not as docs/page-suites.tsv says`);
  return wrong.length === 0;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [server, file] = process.argv.slice(2);
  if (!["native", "sandbox"].includes(server) || !file) throw Error("usage: page-suites.mjs <native|sandbox> <report>");
  process.exitCode = judge(server, file) ? 0 : 1;
}
