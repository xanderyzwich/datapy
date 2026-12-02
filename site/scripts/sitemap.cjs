"use strict";
/*
 * Builds sitemap.xml files from a finished static-site build, with no
 * dependencies. One file, shared by coreydmccarty.dev, datapy and
 * ai-job-search-kit: copy it (and sitemap.test.cjs) as it is, and keep the
 * copies identical. It is CommonJS so that it loads from CommonJS and ESM
 * projects alike (`import sitemap from "./sitemap.cjs"` works).
 *
 * What it guarantees
 *   - Only pages that exist are listed. A page is a built .html file under
 *     outputDir; anything missing from disk is skipped, and so is anything
 *     the site generator never wrote (stale files left over in the output
 *     folder are not listed when you pass `pages`).
 *   - The base URL is configuration, never hard-coded here. The
 *     SITE_BASE_URL environment variable wins over the baseUrl option, so a
 *     local preview can run with SITE_BASE_URL=http://localhost:8080.
 *   - <lastmod> is when the page's SOURCE file last changed, taken from git
 *     (the last commit that touched it), never from the freshly written
 *     output file. A source file with uncommitted changes, or one git does
 *     not know, falls back to its modification time. In a shallow clone git
 *     cannot answer, so <lastmod> is omitted with a warning instead of
 *     publishing a wrong date; in GitHub Actions use
 *     actions/checkout with `fetch-depth: 0`.
 *
 * Usage (see scripts/build-sitemap.cjs in the blog for a full example)
 *
 *   const { generateSitemap, generateSitemapIndex } = require("./sitemap.cjs");
 *   generateSitemap({
 *     baseUrl: "https://example.com",   // an origin: no path
 *     outputDir: "_site",               // where the build wrote its files
 *     pathPrefix: "/docs/",             // where outputDir is served from (default "/")
 *     pages: [{ outputPath, source }],  // optional; default is every .html under outputDir
 *     exclude: [/^\/tags\//, "/404.html"], // optional, see below
 *     file: "sitemap.xml",              // written inside outputDir
 *   });
 *
 * `pages` pairs each built file with the source file it came from. Without
 * it every .html file under outputDir is listed, with no <lastmod>.
 * `exclude` entries are matched against the page's path under outputDir,
 * without pathPrefix: a RegExp is tested against it, a string matches that
 * path exactly, or a whole folder when it ends in "/".
 *
 * A sitemap may only list URLs at or below its own location, and because
 * every URL here is built from outputDir plus pathPrefix, it always does.
 */
const fs = require("node:fs");
const path = require("node:path");
const { execFileSync } = require("node:child_process");

function xmlEscape(text) {
  return String(text)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

// The site's origin with no trailing slash, from SITE_BASE_URL or the option.
function resolveBaseUrl(option) {
  const value = process.env.SITE_BASE_URL || option;
  if (!value) {
    throw new Error("sitemap: no base URL. Pass baseUrl or set SITE_BASE_URL (for example https://example.com).");
  }
  let url;
  try {
    url = new URL(value);
  } catch {
    throw new Error(`sitemap: base URL "${value}" is not a valid absolute URL.`);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new Error(`sitemap: base URL "${value}" must start with http:// or https://.`);
  }
  if (url.pathname !== "/" || url.search || url.hash) {
    throw new Error(`sitemap: base URL "${value}" must be an origin only; put a sub-path in pathPrefix.`);
  }
  return url.origin;
}

function normalizePrefix(prefix) {
  return "/" + String(prefix || "/").replace(/^\/+|\/+$/g, "") + (prefix && prefix !== "/" ? "/" : "");
}

// "/about/" for _site/about/index.html, "/404.html" for _site/404.html;
// null when the file is outside outputDir.
function sitePathFor(outputPath, outputDir) {
  const relative = path.relative(path.resolve(outputDir), path.resolve(outputPath)).split(path.sep).join("/");
  if (!relative || relative.startsWith("../") || relative === "..") return null;
  if (relative === "index.html") return "/";
  if (relative.endsWith("/index.html")) return "/" + relative.slice(0, -"index.html".length);
  return "/" + relative;
}

function isExcluded(sitePath, exclude) {
  return exclude.some((rule) => {
    if (rule instanceof RegExp) return rule.test(sitePath);
    return sitePath === rule || (rule.endsWith("/") && sitePath.startsWith(rule));
  });
}

function htmlFilesUnder(dir) {
  const found = [];
  (function walk(current) {
    for (const entry of fs.readdirSync(current, { withFileTypes: true })) {
      const full = path.join(current, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (/\.html?$/i.test(entry.name)) found.push(full);
    }
  })(path.resolve(dir));
  return found;
}

function toUtc(date) {
  return new Date(date).toISOString().replace(/\.\d{3}Z$/, "Z");
}

let warnedShallow = false;

// When a source file last changed, as a UTC timestamp, or null when it
// cannot be known. See the header for the rules.
function lastModified(sourcePath) {
  if (!sourcePath) return null;
  const file = path.resolve(sourcePath);
  let stat;
  try {
    stat = fs.statSync(file);
  } catch {
    return null;
  }
  const git = (...args) =>
    execFileSync("git", args, { cwd: path.dirname(file), encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim();
  try {
    if (git("rev-parse", "--is-shallow-repository") === "true") {
      if (!warnedShallow) {
        warnedShallow = true;
        console.warn(
          "sitemap: this is a shallow git clone, so file dates are unreliable and <lastmod> is left out. " +
            "In GitHub Actions, give actions/checkout `fetch-depth: 0`."
        );
      }
      return null;
    }
    // A file with changes git has not recorded (or one it does not track)
    // has no commit date worth reporting.
    if (!git("status", "--porcelain", "--", file)) {
      const committed = git("log", "-1", "--format=%cI", "--", file);
      if (committed) return toUtc(committed);
    }
  } catch {
    // git is missing, or this is not a repository: use the file's own date.
  }
  return toUtc(stat.mtime);
}

function write(outputDir, file, xml) {
  const target = path.join(path.resolve(outputDir), file);
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, xml);
  return target;
}

function generateSitemap(options) {
  const { outputDir, pathPrefix = "/", exclude = [], file = "sitemap.xml" } = options;
  if (!outputDir) throw new Error("sitemap: outputDir is required.");
  const baseUrl = resolveBaseUrl(options.baseUrl);
  const prefix = normalizePrefix(pathPrefix);
  const pages = options.pages || htmlFilesUnder(outputDir).map((outputPath) => ({ outputPath, source: null }));

  const sources = new Map(); // site path -> source file
  const skipped = { missing: 0, excluded: 0 };
  for (const page of pages) {
    if (!/\.html?$/i.test(page.outputPath)) continue;
    if (!fs.existsSync(page.outputPath)) {
      skipped.missing++;
      continue;
    }
    const sitePath = sitePathFor(page.outputPath, outputDir);
    if (sitePath === null) continue;
    if (isExcluded(sitePath, exclude)) {
      skipped.excluded++;
      continue;
    }
    sources.set(sitePath, page.source || null);
  }

  let withLastmod = 0;
  const urls = [...sources.keys()].sort().map((sitePath) => {
    const loc = baseUrl + encodeURI(prefix + sitePath.slice(1));
    const modified = options.lastmod === false ? null : lastModified(sources.get(sitePath));
    if (modified) withLastmod++;
    return `  <url>\n    <loc>${xmlEscape(loc)}</loc>${modified ? `\n    <lastmod>${modified}</lastmod>` : ""}\n  </url>`;
  });

  const xml =
    '<?xml version="1.0" encoding="UTF-8"?>\n' +
    '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' +
    urls.join("\n") +
    (urls.length ? "\n" : "") +
    "</urlset>\n";
  return { file: write(outputDir, file, xml), count: urls.length, withLastmod, skipped };
}

// An index of sitemaps. Each entry is a site path such as "/datapy/sitemap.xml"
// (joined to the base URL) or a full URL.
function generateSitemapIndex(options) {
  const { outputDir, sitemaps, file = "sitemap_index.xml" } = options;
  if (!outputDir) throw new Error("sitemap: outputDir is required.");
  if (!Array.isArray(sitemaps) || !sitemaps.length) throw new Error("sitemap: sitemaps must list at least one sitemap.");
  const baseUrl = resolveBaseUrl(options.baseUrl);
  const locs = sitemaps.map((entry) => {
    if (/^https?:\/\//i.test(entry)) return entry;
    if (!entry.startsWith("/")) throw new Error(`sitemap: "${entry}" must be a full URL or start with "/".`);
    return baseUrl + encodeURI(entry);
  });
  const xml =
    '<?xml version="1.0" encoding="UTF-8"?>\n' +
    '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' +
    locs.map((loc) => `  <sitemap>\n    <loc>${xmlEscape(loc)}</loc>\n  </sitemap>`).join("\n") +
    "\n</sitemapindex>\n";
  return { file: write(outputDir, file, xml), count: locs.length };
}

module.exports = { generateSitemap, generateSitemapIndex, lastModified, resolveBaseUrl, sitePathFor };
