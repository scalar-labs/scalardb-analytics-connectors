# Writing the documentation site

This file records how the documentation site under `site/` is written. It is
not a page of the site.

## Audience and scope

- The site is for people who use the connectors: they learn what the
  connectors do, install them, and look up a connector's behavior. Pages are
  written for this reader and presented as HTML.
- `docs/` and the READMEs are for developers of this repository and are read
  as Markdown. The site does not render them. When a site page covers the
  same facts, it restates them for the site's reader instead of reusing the
  Markdown.
- The Architecture section serves readers who want to understand the
  internals or change them, such as writing a connector or an engine adapter.
  It is reorganized for that reader from `docs/`, and links to `docs/` on
  GitHub for the full contract and design decisions.
- For user-facing content, the site's pages are the source of truth. The
  connector READMEs stay as they are for now, so the two overlap.

## Positioning

- Two points set the connectors apart:
  - **Engine-agnostic:** one connector per source serves whichever query
    engine the user runs. This is a design claim. State it as design, and
    say plainly which engines are supported today.
  - **Source-declared semantics:** along with the data, each connector
    returns what the source declares about its data, so that semantic
    catalogs and AI agents can understand data and combine it across
    sources.
- A pushdown never changes query results. This is a requirement every
  connector meets, not a selling point. State it in the body, never in a
  headline. When a connector has a limitation or a case to watch for, such as
  a query whose failure depends on where its filter runs, state it on that
  connector's page in a `::: warning` callout next to the behavior it
  affects.
- Use "declared meaning" and "source-declared semantics" for what sources
  declare. Keep this distinct from semantic layers, whose metrics and
  definitions users author.
- Name competitors only in statements that are sourced and dated; otherwise
  describe categories. Acknowledge prior art instead of claiming to be first.

## Copy

These rules apply to the home page hero and to other short copy, such as
cards and page introductions.

- The largest text states the advantage.
- A tagline makes the headline one step more concrete. It says what the
  product is and reads as a continuation of the headline.
- Write from the reader's point of view: someone who runs one query engine.
  Do not frame the product around several engines, and do not open with
  "Connectors".
- Give a concept with examples. Examples, such as PostgreSQL and Salesforce,
  never form a complete list, and categories never limit the concept: avoid
  "databases and SaaS applications".
- State what the product is and what it brings. Do not describe the
  reader's pain, and do not use "not", "no", "instead of", or "without".
- Do not explain the implementation in copy: no "adapter", ADBC, or
  Substrait, and no lists of metadata kinds. Do not retreat into abstract
  slogans either; the reader must be able to tell what the product is.
- Keep copy uncluttered: use one set of examples and avoid stacked clauses.
  Write a tagline, not an explanation or a checklist.
- Do not promise outcomes such as "correctly", "accurately", "guaranteed",
  or "improves AI accuracy", and avoid clichés such as "AI era", "unlock",
  and "seamless".

## Presentation

- Make the level of detail visible. Use sections, tables, callouts
  (`::: info`, `::: tip`, `::: warning`), collapsible details
  (`::: details`), and footnotes so that readers are not faced with long
  prose.
- Check every visible change in a browser at several widths, at least wide,
  laptop, tablet, and phone, before calling it done. A headline must not
  leave a single word on its own line.

## Revising copy

- Start from the text the owner approved, and change only what the owner's
  comments ask for.
- Check each draft against the rules above before proposing it. A simulated
  reader can surface problems, but it does not add requirements of its own.
