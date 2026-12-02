"use strict";
// Run with: npm test   (node --test scripts/sitemap.test.cjs)
// Shared with datapy and ai-job-search-kit alongside sitemap.cjs: keep identical.
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { execFileSync } = require("node:child_process");
const { generateSitemap, generateSitemapIndex, lastModified, resolveBaseUrl, sitePathFor } = require("./sitemap.cjs");

function tmp() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "sitemap-test-"));
}
function put(root, relative, content = "<html></html>") {
  const file = path.join(root, relative);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, content);
  return file;
}
function locs(xml) {
  return [...xml.matchAll(/<loc>([^<]*)<\/loc>/g)].map((m) => m[1]);
}
function git(cwd, args, env = {}) {
  return execFileSync("git", args, { cwd, encoding: "utf8", env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
}
// A repository with one commit per call, dated as given.
function commit(repo, file, content, isoDate) {
  fs.writeFileSync(path.join(repo, file), content);
  git(repo, ["add", file]);
  git(repo, ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", `change ${file}`], {
    GIT_AUTHOR_DATE: isoDate,
    GIT_COMMITTER_DATE: isoDate,
  });
}
function withEnv(name, value, fn) {
  const before = process.env[name];
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
  try {
    return fn();
  } finally {
    if (before === undefined) delete process.env[name];
    else process.env[name] = before;
  }
}

test("lists only pages that exist", () => {
  const out = tmp();
  const about = put(out, "about/index.html");
  put(out, "index.html");
  const result = withEnv("SITE_BASE_URL", undefined, () =>
    generateSitemap({
      baseUrl: "https://example.com",
      outputDir: out,
      pages: [
        { outputPath: path.join(out, "index.html") },
        { outputPath: about },
        { outputPath: path.join(out, "deleted/index.html") }, // never written
        { outputPath: path.join(out, "feed.xml") }, // not HTML
      ],
    })
  );
  assert.deepEqual(locs(fs.readFileSync(result.file, "utf8")), ["https://example.com/", "https://example.com/about/"]);
  assert.equal(result.skipped.missing, 1);
});

test("without a page list, every built HTML file is listed and stale pages are not invented", () => {
  const out = tmp();
  put(out, "index.html");
  put(out, "a/b/index.html");
  put(out, "404.html");
  put(out, "style.css", "x");
  const result = generateSitemap({ baseUrl: "https://example.com", outputDir: out });
  assert.deepEqual(locs(fs.readFileSync(result.file, "utf8")), [
    "https://example.com/",
    "https://example.com/404.html",
    "https://example.com/a/b/",
  ]);
});

test("a page list leaves out files the generator did not write, even if they sit in the output folder", () => {
  const out = tmp();
  put(out, "index.html");
  put(out, "left-over/index.html"); // stale file from an earlier build
  const result = generateSitemap({ baseUrl: "https://example.com", outputDir: out, pages: [{ outputPath: path.join(out, "index.html") }] });
  assert.deepEqual(locs(fs.readFileSync(result.file, "utf8")), ["https://example.com/"]);
});

test("exclusions: RegExp, exact path, and folder", () => {
  const out = tmp();
  for (const f of ["index.html", "404.html", "tags/a/index.html", "tags/index.html", "page-list/index.html", "keep/index.html"]) put(out, f);
  const result = generateSitemap({
    baseUrl: "https://example.com",
    outputDir: out,
    exclude: ["/404.html", "/tags/", /^\/page-list\//],
  });
  assert.deepEqual(locs(fs.readFileSync(result.file, "utf8")), ["https://example.com/", "https://example.com/keep/"]);
  assert.equal(result.skipped.excluded, 4);
});

test("pathPrefix puts the site's sub-path in every URL, and exclusions ignore it", () => {
  const out = tmp();
  put(out, "index.html");
  put(out, "docs/cli/index.html");
  put(out, "drafts/x/index.html");
  const result = generateSitemap({ baseUrl: "https://example.com", outputDir: out, pathPrefix: "/datapy/", exclude: ["/drafts/"] });
  assert.deepEqual(locs(fs.readFileSync(result.file, "utf8")), ["https://example.com/datapy/", "https://example.com/datapy/docs/cli/"]);
  for (const prefix of ["datapy", "/datapy", "datapy/"]) {
    const again = generateSitemap({ baseUrl: "https://example.com", outputDir: out, pathPrefix: prefix, exclude: ["/drafts/"] });
    assert.deepEqual(locs(fs.readFileSync(again.file, "utf8")), ["https://example.com/datapy/", "https://example.com/datapy/docs/cli/"]);
  }
});

test("the base URL is configuration: option, environment override, and validation", () => {
  assert.equal(withEnv("SITE_BASE_URL", undefined, () => resolveBaseUrl("https://example.com/")), "https://example.com");
  assert.equal(withEnv("SITE_BASE_URL", "http://localhost:8080", () => resolveBaseUrl("https://example.com")), "http://localhost:8080");
  assert.throws(() => withEnv("SITE_BASE_URL", undefined, () => resolveBaseUrl(undefined)), /no base URL/);
  assert.throws(() => withEnv("SITE_BASE_URL", undefined, () => resolveBaseUrl("example.com")), /not a valid absolute URL/);
  assert.throws(() => withEnv("SITE_BASE_URL", undefined, () => resolveBaseUrl("ftp://example.com")), /http/);
  assert.throws(() => withEnv("SITE_BASE_URL", undefined, () => resolveBaseUrl("https://example.com/datapy/")), /pathPrefix/);
});

test("URLs are encoded and XML-escaped", () => {
  const out = tmp();
  put(out, "a&b/index.html");
  put(out, "with space/index.html");
  const result = generateSitemap({ baseUrl: "https://example.com", outputDir: out });
  const xml = fs.readFileSync(result.file, "utf8");
  assert.deepEqual(locs(xml), ["https://example.com/a&amp;b/", "https://example.com/with%20space/"]);
  assert.match(xml, /^<\?xml version="1.0" encoding="UTF-8"\?>\n<urlset xmlns="http:\/\/www\.sitemaps\.org\/schemas\/sitemap\/0\.9">/);
});

test("sitePathFor maps output files to site paths and rejects files outside the output folder", () => {
  const out = tmp();
  assert.equal(sitePathFor(path.join(out, "index.html"), out), "/");
  assert.equal(sitePathFor(path.join(out, "x/index.html"), out), "/x/");
  assert.equal(sitePathFor(path.join(out, "404.html"), out), "/404.html");
  assert.equal(sitePathFor(path.join(out, "../elsewhere/index.html"), out), null);
});

test("lastmod is the source file's last commit, not the output file's time", () => {
  const repo = tmp();
  git(repo, ["init", "-q"]);
  commit(repo, "old.md", "one", "2020-05-27T12:00:00Z");
  commit(repo, "new.md", "two", "2024-01-02T03:04:05Z");
  commit(repo, "old.md", "one, edited", "2021-06-07T08:09:10Z");

  const out = tmp();
  const oldOut = put(out, "old/index.html");
  const newOut = put(out, "new/index.html");
  // the freshly written outputs are as new as can be; the dates must still come from git
  const now = new Date();
  fs.utimesSync(oldOut, now, now);
  fs.utimesSync(newOut, now, now);

  const result = generateSitemap({
    baseUrl: "https://example.com",
    outputDir: out,
    pages: [
      { outputPath: oldOut, source: path.join(repo, "old.md") },
      { outputPath: newOut, source: path.join(repo, "new.md") },
    ],
  });
  const xml = fs.readFileSync(result.file, "utf8");
  assert.match(xml, /<loc>https:\/\/example\.com\/old\/<\/loc>\n    <lastmod>2021-06-07T08:09:10Z<\/lastmod>/);
  assert.match(xml, /<loc>https:\/\/example\.com\/new\/<\/loc>\n    <lastmod>2024-01-02T03:04:05Z<\/lastmod>/);
  assert.equal(result.withLastmod, 2);
});

test("a source file with uncommitted changes, or one git does not know, uses its own modification time", () => {
  const repo = tmp();
  git(repo, ["init", "-q"]);
  commit(repo, "page.md", "one", "2020-01-01T00:00:00Z");
  const mtime = new Date("2026-03-04T05:06:07Z");

  fs.writeFileSync(path.join(repo, "page.md"), "edited, not committed");
  fs.utimesSync(path.join(repo, "page.md"), mtime, mtime);
  assert.equal(lastModified(path.join(repo, "page.md")), "2026-03-04T05:06:07Z");

  const untracked = put(repo, "fresh.md", "new");
  fs.utimesSync(untracked, mtime, mtime);
  assert.equal(lastModified(untracked), "2026-03-04T05:06:07Z");

  const outsideGit = put(tmp(), "loose.md", "x");
  fs.utimesSync(outsideGit, mtime, mtime);
  assert.equal(lastModified(outsideGit), "2026-03-04T05:06:07Z");
});

test("no source, or a missing one, means no lastmod", () => {
  assert.equal(lastModified(null), null);
  assert.equal(lastModified(path.join(tmp(), "nope.md")), null);
  const out = tmp();
  put(out, "index.html");
  const result = generateSitemap({ baseUrl: "https://example.com", outputDir: out, pages: [{ outputPath: path.join(out, "index.html"), source: "does/not/exist.md" }] });
  assert.doesNotMatch(fs.readFileSync(result.file, "utf8"), /lastmod/);
});

test("in a shallow clone the dates cannot be trusted, so lastmod is left out with a warning", () => {
  const origin = tmp();
  git(origin, ["init", "-q"]);
  commit(origin, "a.md", "one", "2020-01-01T00:00:00Z");
  commit(origin, "b.md", "two", "2024-01-01T00:00:00Z");
  const clone = path.join(tmp(), "clone");
  git(os.tmpdir(), ["clone", "-q", "--depth", "1", `file://${origin}`, clone]);
  assert.equal(git(clone, ["rev-parse", "--is-shallow-repository"]).trim(), "true");

  const warnings = [];
  const original = console.warn;
  console.warn = (message) => warnings.push(message);
  try {
    assert.equal(lastModified(path.join(clone, "a.md")), null);
  } finally {
    console.warn = original;
  }
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /fetch-depth: 0/);
  // and only once per run, however many files are asked about
  console.warn = (message) => warnings.push(message);
  try {
    lastModified(path.join(clone, "b.md"));
  } finally {
    console.warn = original;
  }
  assert.equal(warnings.length, 1);
});

test("the output file name and location", () => {
  const out = tmp();
  put(out, "index.html");
  const result = generateSitemap({ baseUrl: "https://example.com", outputDir: out, file: "sitemap-blog.xml" });
  assert.equal(result.file, path.join(out, "sitemap-blog.xml"));
  assert.ok(fs.existsSync(result.file));
  // the sitemap itself is never listed
  const again = generateSitemap({ baseUrl: "https://example.com", outputDir: out, file: "sitemap-blog.xml" });
  assert.deepEqual(locs(fs.readFileSync(again.file, "utf8")), ["https://example.com/"]);
});

test("an empty site still produces a valid, empty sitemap", () => {
  const out = tmp();
  const result = generateSitemap({ baseUrl: "https://example.com", outputDir: out });
  assert.equal(result.count, 0);
  assert.match(fs.readFileSync(result.file, "utf8"), /<urlset[^>]*>\n<\/urlset>\n$/);
});

test("the sitemap index joins paths to the base URL and passes full URLs through", () => {
  const out = tmp();
  const result = generateSitemapIndex({
    baseUrl: "https://example.com",
    outputDir: out,
    sitemaps: ["/sitemap-blog.xml", "/datapy/sitemap.xml", "https://other.example.org/sitemap.xml"],
  });
  assert.equal(path.basename(result.file), "sitemap_index.xml");
  assert.deepEqual(locs(fs.readFileSync(result.file, "utf8")), [
    "https://example.com/sitemap-blog.xml",
    "https://example.com/datapy/sitemap.xml",
    "https://other.example.org/sitemap.xml",
  ]);
  assert.throws(() => generateSitemapIndex({ baseUrl: "https://example.com", outputDir: out, sitemaps: ["relative.xml"] }), /start with/);
  assert.throws(() => generateSitemapIndex({ baseUrl: "https://example.com", outputDir: out, sitemaps: [] }), /at least one/);
});
