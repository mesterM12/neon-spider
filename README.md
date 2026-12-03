<p align="center">
  <img src="docs/neon-spider.svg" width="112" height="112" alt="Neon Spider: a magenta spider on a cyan web">
</p>

<h1 align="center">Neon Spider</h1>

<p align="center">
  <strong>A self-hosted fork of <a href="https://github.com/fastcrw/crw">fastCRW</a> for web scraping, search, and research.</strong>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg" alt="License: AGPL-3.0"></a>
  <a href="https://github.com/fastcrw/crw/tree/v0.50.0"><img src="https://img.shields.io/badge/fastCRW-v0.50.0-0f766e" alt="Based on fastCRW v0.50.0"></a>
  <a href="https://github.com/mesterM12/crw-remote"><img src="https://img.shields.io/badge/client-crw--remote-8b5cf6" alt="Companion client: crw-remote"></a>
</p>

Neon Spider publishes the server patches used with [`crw-remote`](https://github.com/mesterM12/crw-remote), the companion REST CLI. It starts from fastCRW **v0.50.0** and keeps the upstream `crw` and `crw-server` names and API routes. This is an independently maintained fork, not an official fastCRW distribution. Upstream packages and Docker images do not contain these patches.

## Contents

- [What it does](#what-it-does)
- [What this fork changes](#what-this-fork-changes)
- [Quickstart](#quickstart)
- [Connect with crw-remote](#connect-with-crw-remote)
- [Development](#development)
- [Upstream and license](#upstream-and-license)

## What it does

| Task | Server capability |
| --- | --- |
| Read a webpage | Fetch content as Markdown, HTML, plain text, links, or structured data; render JavaScript and capture screenshots when browser services are configured |
| Collect multiple pages | Discover URLs with `map`, follow links with bounded `crawl` jobs, or submit known URLs as a batch |
| Research a topic | Search the web; optionally summarize and cite fetched sources; find papers, related work, citations, and GitHub repositories |
| Extract and compare | Parse PDFs, extract schema-based fields, enrich records, or compare content snapshots |
| Inspect results | Query job status, paginate results, inspect per-URL errors, and ask the server which capabilities are enabled |

## What this fork changes

**Modification notice (2026-12-02):** Neon Spider modifies fastCRW v0.50.0 in the areas below. The public fork includes the same runtime changes as the deployed patch set. A few offline fixtures use synthetic text and reserved addresses for publication (2026-12-03).

| Area | Difference from fastCRW v0.50.0 |
| --- | --- |
| Change tracking | Compute the Markdown diff even when Markdown isn't requested in the response, and reject missing `current.json` for standalone JSON diffs of text |
| Scrape cache | Reuse cached page fetches across output formats without letting rendered content replace a non-rendered result |
| Paper research | Improve paper ID normalization and related-paper, reference, and citing-paper lookup; return candidate-pool and truncation information |
| Search safety | Expand defensive screening of strings in search results, including text addressed to agents |
| API contracts | Document search synthesis and LLM controls in OpenAPI, align the capability response, and reject unsupported LLM overrides rather than silently ignoring them |

These patches do not guarantee consistent browser latency on every site. Page waits and browser actions run within the server-side scrape deadline; `crw-remote --timeout` limits the client HTTP request separately. Job cancellation is asynchronous for extraction: read the terminal job status before treating it as cancelled. Paper passage lookup is for abstracts, not full texts.

## Quickstart

The fork publishes a `linux/amd64` server image to [GitHub Container Registry](https://github.com/mesterM12/neon-spider/pkgs/container/neon-spider). The manually dispatched [publish workflow](.github/workflows/publish-neon-spider.yml) tags it `sha-<full-commit-sha>` and records the immutable `ghcr.io/mesterm12/neon-spider@sha256:…` reference in its run summary. Use that digest in deployments. The published image includes `crw-server` with CDP and impersonated HTTP support; it does not bundle the CLI or the external browser services.

To build and run locally instead, publish the service on loopback only:

```sh
git clone https://github.com/mesterM12/neon-spider.git
cd neon-spider
docker build -t neon-spider:local .
docker run --rm -p 127.0.0.1:3000:3000 neon-spider:local
```

In another terminal, check readiness and scrape a page:

```sh
curl --fail-with-body http://127.0.0.1:3000/ready
curl --fail-with-body http://127.0.0.1:3000/v1/scrape \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://example.com","formats":["markdown"]}'
```

This runs the API image by itself. Search, browser rendering, and LLM-based features need their respective backend services and configuration. See the upstream [self-hosting guide](https://github.com/fastcrw/crw/blob/v0.50.0/docs/docs/self-hosting.md) and the checked-in [example configuration](config.default.toml). Before exposing an instance outside loopback, configure authentication, TLS, and usage limits. Keep bearer keys and provider credentials outside version control.

## Connect with crw-remote

Install [`crw-remote`](https://github.com/mesterM12/crw-remote#install) and set `CRW_API_URL` to your server. `CRW_API_KEY` is needed if you configured server authentication; set it using your local secret store or the CLI's [private TOML config file](https://github.com/mesterM12/crw-remote#connect-to-fastcrw). The local unauthenticated quickstart uses:

```sh
export CRW_API_URL=http://127.0.0.1:3000
crw-remote capabilities
crw-remote scrape https://example.com --text data.markdown
```

Use `capabilities` to check what the configured instance can actually do. The CLI calls the REST API directly; it does not run the scraper or browsers locally.

## Development

The upstream Dockerfile uses Rust 1.100. Use a current compatible Rust toolchain and keep `Cargo.lock` in sync with the sources. The fork retains the upstream workspace and regression tests:

```sh
cargo fmt --all -- --check
cargo test --locked -p crw-crawl -p crw-diff -p crw-search -p crw-server
```

Tests use fixtures or local mock services unless they explicitly require an external dependency. For bugs specific to this fork, include the fork commit, request shape, expected and actual result, and whether the same request fails on upstream v0.50.0. Redact credentials and private infrastructure details.

## Upstream and license

Forked from [fastcrw/crw](https://github.com/fastcrw/crw) at [`v0.50.0`](https://github.com/fastcrw/crw/tree/v0.50.0). Upstream authorship and notices are preserved. The source is licensed under [GNU AGPL v3.0](LICENSE); the separate `crw-remote` CLI is MIT-licensed. This repository contains the corresponding patched source, not deployment credentials, infrastructure config, or operational logs.
