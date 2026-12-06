# KivoDB homepage

A buildless homepage with local CSS, JavaScript, and SVG brand assets. Open `dist/index.html` in a browser. No installation or network access is needed.

For an HTTP preview, run from the repository root:

```sh
python3 -m http.server 4173 --bind 127.0.0.1 --directory website/kivodb/dist
```

Then open `http://127.0.0.1:4173`. Stop the server with Ctrl+C.

## Scope

This draft contains the homepage only. Docs expands to QuickStart, Concept, and API Reference. Each future section opens a coming-soon dialog. Blog uses the same behavior. Benchmarks links to the homepage results table. The downloadable device-rich report is a copy of docs/benchmark.md and should be refreshed when its data changes.

Flexible, Predictable, and Unified form the headline. The smaller slogan reads “Built for evolving records. Designed for mixed workloads.” Predictable refers to explicit resource policies, not a latency guarantee. The user has not approved the final wording.

## Brand

- Background: `#EAEAEA`.
- Main text: `#111111`.
- Logo and accent: `#D53740`.
- `dist/assets/logo.svg`: an original lowercase red wordmark with a slight forward slant.
- `dist/assets/mark.svg`: the first letter of the wordmark, sized for the favicon.
- The Mixed workload illustration uses three unlabeled step traces for confirmed writes, index publication, and installed checkpoints. A real-time query started after write acknowledgment can see that write. They follow C ≤ Q ≤ I. The background continuously scrolls through the illustrated history and can be paused or resumed. Measured performance appears in the benchmark section.
- Motion pauses when the page is hidden or the illustration is offscreen. Reduced-motion preferences default to a static view. Users can pause or resume manually.
- Typographic reference sites consulted: [Acne Studios](https://www.acnestudios.com/) and [COS](https://www.cos.com/). The wordmark and graphic are original; no brand assets were copied.

## Content evidence

- [Architecture](../../docs/architecture.md) defines product scope and resource ownership.
- [Read path](../../docs/read-path.md) defines Dynamic path extraction and snapshot visibility.
- [Write path](../../docs/write-path.md) defines mutation behavior.
- [Dynamic conversion](../../src/engine/storage/dynamic.rs) converts the value column separately from declared keys.
- [Dynamic query tests](../../src/engine/write/test_suites/query_path/dynamic_query_tests.rs) describe heterogeneous values and path extraction across storage states.
- [Resource partitions](../../src/common/config/resources.rs) derive memory and disk budgets.
- [Runtime construction](../../src/engine/runtime.rs) creates separate runtime groups.
- [Write credits](../../src/engine/resources/write_credit.rs) track per-table floors, shared capacity, and bounded waiting.
- [Public mutation API](../../src/engine/api/mod.rs) exposes Put, Update, and Delete.

These sources support feature descriptions. They do not establish a latency guarantee, complete workload independence, or a hard process RSS ceiling. Existing Rust tests were read as evidence; they were not run for this website change.

## Verification

The [benchmark report](../../docs/benchmark.md) supplies the three rounds in the homepage table. Browser rendering requires a local browser.

The site is local and unpublished.
