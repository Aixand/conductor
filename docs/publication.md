# Publish Conductor documentation

Edit the Markdown in Conductor. The [publication manifest](publication.json)
selects articles for the project site. Paths are relative to the repository
root so the same manifest can include the contribution guide, package docs,
Workflow IR, Runner and the Python client.

## Add an article

1. Write a page with one level-one heading. Use relative repository links
   and ordinary Markdown. Keep source frontmatter and raw HTML out of articles.
2. Link it from the [documentation index](README.md) or its component guide.
   Add its file, stable slug, section and navigation order to the manifest.
   Use `"collection": "examples"` for a runnable walkthrough.
3. Run the example and preview the import. Check links, headings and the
   expected outputs. Generated snapshots belong in the site repository.

## Preview local edits

With the sibling project site's Node dependencies installed, run from the
Conductor root in a POSIX shell.

```sh
mkdir -p .work
preview="$(mktemp -d "$PWD/.work/docs-preview.XXXXXX")"
node ../project-site/scripts/sync-docs.mjs --source "$PWD" \
  --repository https://github.com/Aixand/conductor \
  --working-tree --output "$preview"
```

Review `src/content/docs/conductor`, `src/content/examples/conductor` and
`src/content-imports/conductor.json` under the preview directory. The importer
checks local files and heading anchors and rewrites links between selected
articles. Preview metadata marks these files as uncommitted. Keep them local.

## Import a release

The site needs a project entry for `conductor` and a corresponding publication
allowlist entry before it can serve these routes. Check `src/content/projects/`,
`src/lib/publication.mjs`, `scripts/check-site.mjs` and the site's
`docs/publication.md`. Select a reviewed Conductor commit
available on the remote so that source links resolve.

From the sibling `project-site` checkout, set `revision` to the full 40-character
commit ID and run

```sh
npm run docs:sync -- --source ../conductor \
  --repository https://github.com/Aixand/conductor \
  --manifest docs/publication.json --revision "$revision" --output .
npm run build
```

Review the generated articles and provenance together. Check renamed routes
and redirects separately because sync leaves old files in place. Deployment
is a separate site operation.
