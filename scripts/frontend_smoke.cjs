/* 页面 DOM 级冒烟（可选的前端验证）。
 *
 * 前置：先启动栈（bash scripts/serve_stack.sh 或 docker compose up），
 * 并在某处安装 jsdom（npm install jsdom，或 npm i -g jsdom 后设 NODE_PATH）。
 * 运行：node scripts/frontend_smoke.cjs
 *
 * 用 jsdom 加载真实 app/static/index.html，fetch 转发到真实后端，
 * 依次点击「旧路慢回」「新路短时丢包」和主「开始演练」按钮，
 * 断言结论横幅、边界标记、编号 chips、表格与 SVG 时间线。
 */
const fs = require("fs");
const path = require("path");

let JSDOM, VirtualConsole;
try {
  ({ JSDOM, VirtualConsole } = require("jsdom"));
} catch {
  ({ JSDOM, VirtualConsole } = require("/tmp/jsdom-test/node_modules/jsdom"));
}

const WEB = process.env.WEB_BASE || "http://127.0.0.1:8000";
const ROOT = path.resolve(__dirname, "..");
const html = fs.readFileSync(path.join(ROOT, "app", "static", "index.html"), "utf-8");
const vc = new VirtualConsole();
const jsErrors = [];
vc.on("jsdomError", (e) =>
  jsErrors.push("jsdomError: " + (e && e.stack ? e.stack : String(e))));

const dom = new JSDOM(html, {
  url: WEB + "/",
  runScripts: "dangerously",
  virtualConsole: vc,
  beforeParse(window) {
    window.fetch = (input, init) =>
      globalThis.fetch(new URL(String(input), WEB).toString(), init);
    window.addEventListener("error", (e) =>
      jsErrors.push("window.error: " + (e.error && e.error.stack || e.message)));
  },
});
const doc = dom.window.document;
const failures = [];
function check(name, cond, detail) {
  console.log(`  [${cond ? "PASS" : "FAIL"}] ${name}${detail ? " — " + detail : ""}`);
  if (!cond) failures.push(name + (detail ? ` :: ${detail}` : ""));
}
async function waitFor(pred, timeoutMs, label) {
  const t0 = Date.now();
  while (Date.now() - t0 < timeoutMs) {
    let v;
    try { v = pred(); } catch { v = null; }
    if (v) return true;
    await new Promise((r) => setTimeout(r, 250));
  }
  throw new Error("等待超时: " + label);
}
const text = (id) => (doc.getElementById(id)?.textContent || "").trim();
const chipTexts = () =>
  Array.from(doc.querySelectorAll("#missingChips .chip"))
    .map((c) => c.textContent.replace(/\s+/g, " ").trim());
const chipSeqs = () =>
  chipTexts().map((t) => (t.match(/#(\d+)/) || [])[1]).filter(Boolean).map(Number);

(async () => {
  try {
    await waitFor(() => text("healthText").includes("正常"), 8000, "health");
    check("健康徽标变正常", text("healthText").includes("正常"), text("healthText"));

    console.log("\n[页面] 点击「试跑：旧路慢回」");
    doc.querySelector('[data-sc="old_slow"]').click();
    await waitFor(() => text("verdictBox").includes("已圈定割接断流窗口"), 35000, "old-slow 结论");
    await new Promise((r) => setTimeout(r, 300));
    check("状态 pill=已完成", text("statePill").includes("已完成"), text("statePill"));
    check("旧路末标记 #5", text("mOldSeq") === "#5", text("mOldSeq"));
    check("新路首标记 #9", text("mNewSeq") === "#9", text("mNewSeq"));
    check("窗口显示 2.00 s", text("mGap").includes("2.00"), text("mGap"));
    check("区间 chips=[6,7,8]", JSON.stringify(chipSeqs()) === "[6,7,8]", JSON.stringify(chipTexts()));
    check("chips 标注迟到", chipTexts().every((t) => t.includes("迟到")), JSON.stringify(chipTexts()));
    check("明细表 20 行", doc.querySelectorAll("#probeBody tr").length === 20,
      String(doc.querySelectorAll("#probeBody tr").length));
    const svg1 = doc.querySelector("svg.timeline");
    check("SVG 时间线已渲染", !!svg1 && svg1.querySelectorAll("circle,polygon").length >= 20);
    check("SVG 含标签 旧末 #5 / 新首 #9",
      svg1.textContent.includes("旧末 #5") && svg1.textContent.includes("新首 #9"));
    check("SVG 失败菱形 3 个", svg1.querySelectorAll("polygon").length === 3,
      String(svg1.querySelectorAll("polygon").length));
    check("事件日志有 switch/reply_late",
      doc.getElementById("eventLog").textContent.includes("到达切换时刻") &&
      doc.getElementById("eventLog").textContent.includes("回包迟到"));

    console.log("\n[页面] 点击「试跑：新路短时丢包」");
    doc.querySelector('[data-sc="new_loss"]').click();
    await waitFor(() => text("mNewSeq") === "#12" && text("verdictBox").includes("已圈定"),
      35000, "new-loss 结论");
    await new Promise((r) => setTimeout(r, 300));
    check("旧路末标记 #8", text("mOldSeq") === "#8", text("mOldSeq"));
    check("新路首标记 #12", text("mNewSeq") === "#12", text("mNewSeq"));
    check("窗口显示 2.00 s", text("mGap").includes("2.00"), text("mGap"));
    check("区间 chips=[9,10,11]", JSON.stringify(chipSeqs()) === "[9,10,11]", JSON.stringify(chipTexts()));
    check("丢包 chips 为等待超时（无迟到）",
      chipTexts().length === 3 && chipTexts().every((t) => t.includes("等待超时") && !t.includes("迟到")),
      JSON.stringify(chipTexts()));
    check("SVG 失败菱形 3 个", doc.querySelectorAll("svg.timeline polygon").length === 3);

    console.log("\n[页面] 取消故障勾选并点击「开始割接演练」");
    doc.getElementById("inOldSlow").checked = false;
    doc.getElementById("inNewLoss").checked = false;
    doc.getElementById("btnStart").click();
    await waitFor(
      () => text("statePill").includes("已完成") &&
            doc.querySelector("#missingChips .no-missing")?.textContent.includes("编号相邻"),
      35000, "baseline 完成且区间为空",
    );
    await new Promise((r) => setTimeout(r, 300));
    check("基线 旧末 #8 / 新首 #9",
      text("mOldSeq") === "#8" && text("mNewSeq") === "#9",
      `${text("mOldSeq")} / ${text("mNewSeq")}`);
    check("区间提示编号相邻无失败",
      doc.querySelector("#missingChips .no-missing").textContent.includes("编号相邻"));
    check("统计 总发送 20 / 成功 20",
      text("stTotal") === "20" && text("stOk") === "20",
      `${text("stTotal")}/${text("stOk")}`);
    check("开始按钮恢复可用", doc.getElementById("btnStart").disabled === false);
    check("取消按钮已隐藏", doc.getElementById("btnCancel").style.display === "none");

    console.log("\n[页面] 转发器回程状态卡片（固定开销核对）");
    // 卡片每 1s 轮询 /api/forwarders，等待真实数据回填
    await waitFor(() => {
      const t = doc.getElementById("fwdOldTimers")?.textContent;
      return t === "1"; // 清理定时器恒为 1
    }, 8000, "转发器状态回填");
    check("旧路卡片存在且清理定时器=1",
      doc.getElementById("fwdBoxOld") && doc.getElementById("fwdOldTimers").textContent === "1",
      doc.getElementById("fwdOldTimers")?.textContent);
    check("新路卡片存在且清理定时器=1",
      doc.getElementById("fwdBoxNew") && doc.getElementById("fwdNewTimers").textContent === "1",
      doc.getElementById("fwdNewTimers")?.textContent);
    const oldRoutes = doc.getElementById("fwdOldRoutes").textContent;
    const newRoutes = doc.getElementById("fwdNewRoutes").textContent;
    check("两路回程路由数为有界小整数（按轮次，不随探测数增长）",
      Number.isInteger(+oldRoutes) && +oldRoutes >= 0 && +oldRoutes <= 4 &&
      Number.isInteger(+newRoutes) && +newRoutes >= 0 && +newRoutes <= 4,
      `old=${oldRoutes} new=${newRoutes}`);
    check("卡片明细含轮次 run/TTL 信息",
      doc.getElementById("fwdOldDetail").textContent.includes("清扫间隔") &&
      doc.getElementById("fwdNewDetail").textContent.includes("TTL"));
    check("跨轮旧包丢弃计数已渲染（整数）",
      Number.isInteger(+doc.getElementById("fwdOldStale").textContent) &&
      Number.isInteger(+doc.getElementById("fwdNewStale").textContent));

    await new Promise((r) => setTimeout(r, 500));
    if (jsErrors.length) {
      console.log("\n页面 JS 错误：");
      jsErrors.forEach((e) => console.log("  " + e.split("\n").slice(0, 4).join("\n  ")));
    }
    check("无未捕获页面脚本错误", jsErrors.length === 0, `${jsErrors.length} 条`);
  } catch (e) {
    failures.push("harness 异常: " + e.stack);
    console.error("HARNESS ERROR:", e);
  }

  console.log("\n" + "=".repeat(60));
  if (failures.length) {
    console.log(`页面冒烟失败 ${failures.length} 项：`);
    failures.forEach((f) => console.log("  - " + f));
    process.exit(1);
  }
  console.log("🎉 页面 DOM 冒烟全部通过（3 轮真实演练经页面驱动）");
  process.exit(0);
})();
