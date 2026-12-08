# pgvis website

The pgvis product site and documentation share an Astro static build. Starlight supplies the documentation sidebar, search, theme switcher, and code examples.

## Run locally

From the repository root:

```sh
cd website
nix develop .. -c npm ci
nix develop .. -c npm run dev
```

Use `nix develop .. -c npm run build` for the production build and `nix develop .. -c npm run preview` to inspect it. Pagefind builds the documentation search index during the production build.

## Edit the site

| Content | Location |
| --- | --- |
| Home, roadmap, brand assets, blog pages | `src/pages/` |
| Shared product navigation and footer | `src/layouts/Landing.astro` |
| Product and article styles | `public/styles/` |
| Documentation articles and code examples | `src/content/docs/` |
| Documentation navigation and appearance | `astro.config.mjs`, `src/styles/custom.css`, `src/components/` |
| Blog posts | `src/content/blog/` |
| Downloadable assets and response headers | `public/` |

Give each MDX file a frontmatter title and description. The layout supplies the page heading, so start sections at heading level two. Add documentation to the appropriate sidebar group in `astro.config.mjs`. Blog posts also require a date and author. Draft posts are excluded from published routes.

The CLI and Rust crates define supported features. Check examples against those entry points, including backend, schema name, and authentication settings. Cloudflare serves `dist/` using the routes in `wrangler.toml`.
