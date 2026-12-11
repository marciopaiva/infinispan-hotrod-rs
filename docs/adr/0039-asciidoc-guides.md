# ADR 0039: User guides in AsciiDoc

## Status

Accepted on 2026-12-11 (#226).

## Context

Issue #226 asks for a `documentation` directory in AsciiDoc, written
to the rules the other Infinispan repositories follow
(`documentation/AI-CODE.md` in `infinispan/infinispan`). Those rules
come from Red Hat modular documentation:

* A title (a guide) includes stories (assemblies), and a story
  includes topics.
* A topic is a concept (`con_`), a procedure (`proc_`) or a reference
  (`ref_`), and its id carries `{context}` so it can be reused.
* Code examples live in their own files and are included.
* Prose is in the active voice, one sentence per line, with no
  contractions, and says `{brandname}` instead of the product name.

The official clients do not all apply them the same way.
`infinispan/js-client` follows the whole model: `titles/`, `stories/`,
`topics/`, `topics/code_examples/` and `topics/attributes/`.
`infinispan/infinispan-go-client` keeps the writing rules but has a
single `index.adoc` that includes flat topics. Its release workflow
runs `asciidoctor` and attaches the HTML to the GitHub release as a
zip.

The documentation today is Markdown: this repository's `README.md`,
`hotrod-protocol/README.md` and `php-ext/README.md`, the decision
records, and the README of each package in `infinispan-php`,
`infinispan-laravel`, `infinispan-symfony` and `infinispan-psr`.

## Decision

1. **Two guides, one `documentation/` directory, in this repository.**
   The Rust client guide and the PHP extension guide share the
   directory. Topics both need, such as connecting, authentication,
   TLS and the `hotrod://` URI, are written once and included by both
   guides with a different `{context}`.

2. **The JavaScript client's layout.** It is the one the rules in #226
   describe:

   ```
   documentation/
   ├── index.adoc                  Links to both guides
   ├── CONTRIBUTING.adoc           The writing rules
   ├── titles/rust-client/         rust-client.adoc, stories.adoc
   ├── titles/php-extension/       php-extension.adoc, stories.adoc
   ├── stories/assembly_*.adoc
   └── topics/
       ├── {con,proc,ref}_*.adoc
       ├── attributes/community-attributes.adoc
       └── code_examples/          PHP examples
   ```

   There is no downstream attribute file: this client is not part of
   Red Hat Data Grid.

3. **Examples that are compiled.** The Rust examples are
   `hotrod-protocol/examples/*.rs`, which `cargo clippy --all-targets`
   already builds, and the guide includes the regions it needs with
   `tag::name[]` comments. An example that stops compiling then fails
   the gate instead of rotting in the guide. They stay out of the
   published crate through `exclude`. The PHP examples are files in
   `topics/code_examples/`, checked with `php -l` in CI.

4. **The writing rules live in `documentation/CONTRIBUTING.adoc`.**
   They are the Infinispan rules, with this repository's terminology
   added. They are not in a file named `AI-CODE.md`, as in the Go and
   JavaScript clients: this repository keeps no file that names AI
   tooling.

5. **CI builds the HTML; releases attach it.** A CI job runs
   `asciidoctor` on both guides with warnings as errors, so a broken
   include or cross reference fails the pull request. The release
   workflow attaches the HTML as a zip, as the Go client does.
   `asciidoctor` is a build tool, not a dependency of the crate or of
   the extension. GitHub Pages can come later, if a fixed link is
   wanted.

6. **The framework packages keep Markdown.** `infinispan-laravel`,
   `infinispan-symfony` and `infinispan-psr` stay with their READMEs,
   which Packagist shows and PHP developers read. The PHP guide gets a
   chapter on frameworks with the basic setup of each package and a
   link to its README. `infinispan-php`, which only packages the
   binaries, links to the PHP guide.

7. **The READMEs stay.** crates.io and Packagist show them. They keep a
   short introduction and the first example, and link to the guides
   for the rest. The decision records remain the place for why;
   the guides say how.

## Consequences

* The work comes in steps: this record; then the directory, the CI
  build and the Rust guide; then the PHP guide with its frameworks
  chapter; then the READMEs trimmed to point at the guides.
* A change to the public API, or to what the extension exposes, now
  updates the guide in the same pull request.
* Each topic says `{brandname}`, which `community-attributes.adoc` sets
  to Infinispan.
