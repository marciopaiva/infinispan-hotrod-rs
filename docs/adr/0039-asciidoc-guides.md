# ADR 0039: User guides in AsciiDoc

## Status

Accepted on 2026-12-11 (#226). Revised the same day, before any guide
was merged: the layout follows the Go and .NET clients instead of the
JavaScript client, and the PHP guide moves to `infinispan-php`.

## Context

Issue #226 asks for a `documentation` directory in AsciiDoc, written
to the rules the other Infinispan repositories follow
(`documentation/AI-CODE.md` in `infinispan/infinispan`).

The active Infinispan clients use two layouts:

* **Flat**, in `go-client`, `dotnet-client` and `cpp17-client`: one
  `documentation/index.adoc` sets the attributes and includes one file
  per chapter from `topics/`, named after its subject
  (`cache-operations.adoc`, `near-caching.adoc`). Each chapter starts
  with a `==` heading. The three clients use the same chapter names,
  and the same `docinfo/`, `css/toc.css` and `js/toc.js`, which turn
  the table of contents into a searchable tree.
* **Modular**, in `js-client` and the older `cpp-client`: titles
  include stories (assemblies), which include concept, procedure and
  reference topics whose ids carry `{context}`. These two clients are
  also published in the Red Hat Data Grid documentation, which is why
  they carry a downstream attribute file; the modular model exists so
  topics can be reused across those books.

The releases of the Go, .NET and JavaScript clients attach a
`docs.zip` with the user guide at its root and the API reference in
`api/`.

The documentation today is Markdown: this repository's `README.md`,
`hotrod-protocol/README.md` and `php-ext/README.md`, the decision
records, and the README of each package in `infinispan-php`,
`infinispan-laravel`, `infinispan-symfony` and `infinispan-psr`.

## Decision

1. **One guide per repository.** This repository holds the Rust client
   guide. The PHP extension guide lives in `infinispan-php`, the
   repository the extension is released and installed from, with the
   same layout.

2. **The flat layout of the Go and .NET clients.** This client is not
   part of Red Hat Data Grid, so the reuse the modular model is for
   does not apply, and the newer clients are the closer match:

   ```
   documentation/
   ├── index.adoc          Attributes, then the chapters in order
   ├── CONTRIBUTING.adoc   The layout and writing rules
   ├── topics/*.adoc       One chapter per file
   ├── docinfo/            Head of the HTML, loading the TOC tree
   ├── css/toc.css
   └── js/toc.js
   ```

   Chapters keep the names the Go and .NET clients use, so a reader
   finds the same chapter in each client. Chapters for features they
   lack, such as server tasks and monitoring, get names in the same
   style. `docinfo/`, `css/` and `js/` are copied unchanged from those
   clients (Apache-2.0), so the guide looks and navigates like theirs.

3. **Examples that are compiled.** Here the guide differs from the Go
   client, which writes its code inline. The Rust examples are
   `hotrod-protocol/examples/*.rs`, which `cargo clippy --all-targets`
   already builds, and a chapter includes the regions it needs with
   `tag::name[]` comments. An example that stops compiling then fails
   the gate instead of rotting in the guide. The rendered HTML is the
   same as with inline code. The examples stay out of the published
   crate through `exclude`.

4. **The writing rules live in `documentation/CONTRIBUTING.adoc`.**
   They are the Infinispan rules, with this repository's terminology
   added. They are not in a file named `AI-CODE.md`, as in the Go and
   JavaScript clients: this repository keeps no file that names AI
   tooling.

5. **CI builds the HTML; releases attach `docs.zip`.**
   `ci/build-docs.sh` runs `asciidoctor` with warnings as errors, so a
   broken include or cross reference fails the pull request. With
   `--zip` it adds the `cargo doc` output in `api/` and packages both
   as `docs.zip`, which the release workflow attaches, as the Go and
   .NET clients do. `asciidoctor` is a build tool, not a dependency of
   the crate or of the extension. The other clients also notify
   `infinispan.github.io` of a release; that needs a token from the
   Infinispan organization and is left out.

   GitHub does not render `include::` directives, so the guide read on
   GitHub shows neither its chapters nor its examples. Each repository
   therefore also publishes the HTML to GitHub Pages on every push to
   `main` that touches the guide: the Rust guide at
   `https://marciopaiva.github.io/infinispan-hotrod-rs/` and the PHP
   guide at `https://marciopaiva.github.io/infinispan-php/`, as
   `cpp17-client` does. The READMEs link there.

6. **The framework packages keep Markdown.** `infinispan-laravel`,
   `infinispan-symfony` and `infinispan-psr` stay with their READMEs,
   which Packagist shows and PHP developers read. The PHP guide gets a
   chapter on frameworks with the basic setup of each package and a
   link to its README.

7. **The READMEs stay.** crates.io and Packagist show them. They keep a
   short introduction and the first example, and link to the guides
   for the rest. The decision records remain the place for why;
   the guides say how.

## Consequences

* The work comes in steps: this record; then the Rust guide with its
  CI build; then the PHP guide in `infinispan-php`, with its
  frameworks chapter; then the READMEs trimmed to point at the guides.
* A change to the public API, or to what the extension exposes, now
  updates the guide in the same pull request.
* A change to the shared navigation files in the Go and .NET clients
  is copied here by hand.
