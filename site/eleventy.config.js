// Builds the documentation site from the markdown that already lives in the
// repository. Nothing is written by hand for the site: the pages listed in
// PAGES are copied into _content/ with their links rewritten, then rendered.
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { generateSitemap, sitePathFor } from "./scripts/sitemap.cjs";

const SITE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(SITE, "..");
const REPOSITORY = "https://github.com/xanderyzwich/datapy";
// The places the project lives. The site, the repository and the PyPI page
// each link to the other two.
const LINKS = {
  repository: REPOSITORY,
  pypi: "https://pypi.org/project/datapy/",
  home: "https://coreydmccarty.dev/",
  // The main site's theme tokens, loaded over this site's own copy of them.
  theme: process.env.SITE_THEME_URL || "https://coreydmccarty.dev/css/theme.css",
};
const PATH_PREFIX = process.env.SITE_PATH_PREFIX || "/datapy/";

// Repository file -> address on the site, in navigation order.
const PAGES = {
  "README.md": { url: "/", nav: "home" },
  "docs/cli.md": { url: "/cli/", nav: "command-line" },
  "docs/python-api.md": { url: "/python-api/", nav: "python" },
  "docs/sql-support.md": { url: "/sql-support/", nav: "queries" },
  "docs/performance.md": { url: "/performance/", nav: "large-files" },
  "CHANGELOG.md": { url: "/changelog/", nav: "changelog" },
  "CONTRIBUTING.md": { url: "/contributing/", nav: "contributing" },
  "docs/README.md": { url: "/docs/" },
};

function siteUrl(url) {
  return PATH_PREFIX.replace(/\/$/, "") + url;
}

// Point a relative markdown link at the matching site page, or at the file
// on GitHub when it is not part of the site.
function rewriteLinks(markdown, source) {
  return markdown.replace(/\]\(([^)\s]+)\)/g, (whole, target) => {
    if (/^([a-z]+:|#|\/)/i.test(target)) return whole;
    const [file, anchor] = target.split("#");
    const resolved = path.posix.normalize(
      path.posix.join(path.posix.dirname(source), file),
    );
    const page = PAGES[resolved];
    const address = page
      ? siteUrl(page.url)
      : `${REPOSITORY}/blob/master/${resolved}`;
    return `](${address}${anchor ? "#" + anchor : ""})`;
  });
}

// The released version, read from the package so the site never states it twice.
function packageVersion() {
  const source = fs.readFileSync(
    path.join(REPO_ROOT, "datapy", "__init__.py"),
    "utf8",
  );
  return source.match(/^__version__ = "([^"]+)"/m)[1];
}

// Tailwind reads the layout for the classes in use and writes one stylesheet.
function buildStyles() {
  execFileSync(
    "npx",
    ["@tailwindcss/cli", "-i", "styles/site.css", "-o", "_site/assets/site.css", "--minify"],
    { cwd: SITE, stdio: ["ignore", "ignore", "inherit"] },
  );
}

function prepareContent() {
  const content = path.join(SITE, "_content");
  fs.rmSync(content, { recursive: true, force: true });
  fs.mkdirSync(content);
  for (const [source, page] of Object.entries(PAGES)) {
    const markdown = fs.readFileSync(path.join(REPO_ROOT, source), "utf8");
    const heading = markdown.match(/^# (.+)$/m);
    const frontMatter = [
      "---",
      `title: ${JSON.stringify(heading ? heading[1] : "datapy")}`,
      `permalink: ${JSON.stringify(page.url)}`,
      "layout: page.njk",
      `source: ${JSON.stringify(source)}`,
      "---",
      "",
    ].join("\n");
    const name = source.replace(/\//g, "__");
    fs.writeFileSync(
      path.join(content, name),
      frontMatter + rewriteLinks(markdown, source),
    );
  }
}

// Written once a production build has finished. Sources are the real files at
// the repository root, not the generated copies in _content/ (those are not
// tracked by git, so their dates would be the time of the build).
function writeSitemap({ dir, results, runMode, outputMode }) {
  if (runMode !== "build" || outputMode !== "fs") return;
  const sources = new Map(
    Object.entries(PAGES).map(([source, page]) => [page.url, source]),
  );
  const sitemap = generateSitemap({
    baseUrl: LINKS.home,
    outputDir: dir.output,
    pathPrefix: PATH_PREFIX,
    pages: results.map(({ outputPath }) => {
      const source = sources.get(sitePathFor(outputPath, dir.output));
      return { outputPath, source: source && path.join(REPO_ROOT, source) };
    }),
  });
  console.log(
    `[sitemap] ${sitemap.count} pages, ${sitemap.withLastmod} with a last-modified date`,
  );
}

export default function (eleventyConfig) {
  prepareContent();
  eleventyConfig.on("eleventy.after", buildStyles);
  eleventyConfig.on("eleventy.after", writeSitemap);
  eleventyConfig.addWatchTarget("./styles/");
  eleventyConfig.addGlobalData("links", LINKS);
  eleventyConfig.addGlobalData("version", packageVersion());
  eleventyConfig.addGlobalData(
    "navigation",
    Object.values(PAGES).filter((page) => page.nav),
  );
  // _content is generated and gitignored, but must still be read.
  eleventyConfig.setUseGitIgnore(false);
  eleventyConfig.ignores.add("node_modules/**");
  return {
    dir: { input: "_content", includes: "../_includes", output: "_site" },
    pathPrefix: PATH_PREFIX,
    templateFormats: ["md"],
    // The docs contain shell and SQL, never template syntax.
    markdownTemplateEngine: false,
  };
}
