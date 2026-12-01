// Builds the documentation site from the markdown that already lives in the
// repository. Nothing is written by hand for the site: the pages listed in
// PAGES are copied into _content/ with their links rewritten, then rendered.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SITE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(SITE, "..");
const REPOSITORY = "https://github.com/xanderyzwich/datapy";
const PATH_PREFIX = process.env.SITE_PATH_PREFIX || "/datapy/";

// Repository file -> address on the site, in navigation order.
const PAGES = {
  "README.md": { url: "/", nav: "Home" },
  "docs/cli.md": { url: "/cli/", nav: "Command line" },
  "docs/python-api.md": { url: "/python-api/", nav: "Python API" },
  "docs/sql-support.md": { url: "/sql-support/", nav: "What a query can do" },
  "docs/performance.md": { url: "/performance/", nav: "Large files and pipes" },
  "CHANGELOG.md": { url: "/changelog/", nav: "Changelog" },
  "CONTRIBUTING.md": { url: "/contributing/", nav: "Contributing" },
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

export default function (eleventyConfig) {
  prepareContent();
  eleventyConfig.addPassthroughCopy({ assets: "assets" });
  eleventyConfig.addGlobalData("repository", REPOSITORY);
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
