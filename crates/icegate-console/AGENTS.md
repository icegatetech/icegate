# AGENTS.md: icegate-console

How to write UI code in this crate. The root [AGENTS.md](../../AGENTS.md) and
[RUST.md](../../RUST.md) apply as well.

## Basecoat components first

- The UI is built from [Basecoat](https://basecoatui.com/) components. Wherever Basecoat has a
  component for an element, render that component's markup: its class names, data attributes
  and ARIA roles. Never rebuild a component's look from Tailwind utilities.
- Utilities in markup only lay out and space components (gap, margin, width, alignment,
  wrapping, overflow) or pick a theme colour token.
- `assets/app.css` holds only what no Basecoat component covers. Each rule's comment states the
  gap it fills, and every class or data attribute it selects on is either Basecoat's or htmx's
  own, or listed with its reason in `DOCUMENTED_GAPS` in
  [`tests/stylesheet_it.rs`](tests/stylesheet_it.rs), which fails on any other.
- A component that needs Basecoat's JavaScript: serve its script from the pinned package in
  [`scripts/build-assets.sh`](scripts/build-assets.sh) and load it in the shell
  (`src/web/shell.rs`) after Basecoat's runtime. Serve only the scripts of components in use.
- Basecoat's version and checksum are pinned together in `scripts/build-assets.sh`. Bump both in
  one change, and check the markup of every component the crate renders against that version's
  documentation.
- Content that htmx swaps in is set up by Basecoat's runtime, which watches the page for
  components; do not initialise components by hand.
