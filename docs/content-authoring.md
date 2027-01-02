# Content Authoring

## Blog Posts

Create a UTF-8 Markdown file in `posts/`. The filename becomes the URL slug:
`posts/example-topic.md` is served at `/blog/example-topic`.

```markdown
---
title: "A descriptive title"
date: 2026-12-03
excerpt: "A short summary for the blog index and search results."
slug: /blog/example-topic
meta_title: "A descriptive SEO title"
meta_description: "A concise description for search and social previews."
tags: ["research", "strategy"]
placeholder: false
---

Write the introduction here. The page renders `title` as the H1.

## First section

Use Markdown for paragraphs, lists, links, tables, and images.
```

- Use an unquoted `YYYY-MM-DD` date. Future-dated and empty posts are excluded
  from the blog index, RSS feed, and sitemap. `placeholder: true` shows the
  existing coming-soon page instead of the article and is excluded from those
  published surfaces.
- The Markdown filename determines the route (`posts/example-topic.md` becomes
  `/blog/example-topic`). Keep a frontmatter `slug`, when supplied, aligned with
  that route. `meta_title` and `meta_description` override the page's SEO and
  social-preview text; they default to `title` and `excerpt`.
- Use descriptive headings starting with `##`, and relative links for local
  pages. Check claims and pricing against the current site before publishing.
- Place approved, optimized images under `static/` and reference them with
  meaningful alt text, for example `![Creator profile](/static/profile.webp)`.
  Do not point to files that have not been added yet.

## Comparison Pages

The alternatives hub and four comparison pages use the Markdown files in
`posts/comparisons/`, separate from the blog index and RSS feed. Each file has
`title`, `excerpt`, and a Markdown body; the title is rendered as the page H1.
Replace the placeholder text with the supplied draft, preserve its claims as
provided, and flag anything that appears stale for review instead of silently
changing it. Set `placeholder: false` to mark the source as complete.

The hub and comparisons currently use `/static/lists_shots_so.png` as a
temporary ViralVibes image. Replace it with the intended image when available.
Competitor screenshot slots remain HTML comments; replace each comment with an
approved Markdown image when the asset is available. These comments do not
produce broken image requests.

Unlike blog placeholders, comparison placeholders are deliberately public,
indexable, and included in the sitemap while content is pending. They render
their Markdown bodies regardless of `placeholder` or `date`. The five public
pages use the same anonymous navigation for every visitor to protect shared
cache responses; this does not change the visitor's session.

To add another comparison URL, update the explicit comparison slug allowlist,
public auth pattern, and static sitemap routes, and add route, auth, and sitemap
tests. Merely adding a Markdown file does not create a public route.

## Verify

Run the application with the project environment and visit the new page. Check
the title, copy, links, images, canonical URL, and sitemap before deployment.
Run the focused checks from the repository root:

```sh
python -m pytest tests/test_blog.py tests/test_sitemap.py tests/test_auth_conversion.py tests/test_public_page_cache.py -o addopts=
```

Comparison responses request CDN caching, but headers alone do not prove a cache
hit. After deployment, check the deployed response and `x-vercel-cache`; the
shared sitemap may take time to refresh because it is cached.
