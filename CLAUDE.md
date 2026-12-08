# CLAUDE.md

## 1. Think Before Coding
Don't assume. Don't hide confusion. Surface tradeoffs.

Before implementing:
- State your assumptions explicitly. If uncertain, ask.
- If multiple interpretations exist, present them.
- If a simpler approach exists, say so.
- If something is unclear, stop. Name what's confusing.
- Always provide a high level design plan

## 2. Simplicity First
Minimum code that solves the problem. Nothing speculative.

- No features beyond what was asked.
- No abstractions for single-use code.
- No “flexibility” that wasn't requested.
- If 200 lines could be 50, rewrite it.

## 3. Surgical Changes
Touch only what you must. Clean up only your own mess.

- Don't refactor things that aren't broken.
- Match existing style, even if you'd do it differently.
- If you notice dead code, mention it — don't delete it.

## 4. Goal-Driven Execution
Define success criteria. Loop until verified.

Transform tasks into verifiable goals:
- “Fix the bug” → “Reproduce it in a test, then fix”
- “Refactor X” → “Ensure tests pass before and after”

## Development

- Check for relevant Rust crates already in `Cargo.lock` before adding new dependencies.
- For launching terminal tasks (cargo, rustc, postgres, node/npm), use `nix develop -c ...`.
- Workspace crates: `pgvis-core` (I/O-free engine), `pgvis-postgres`, `pgvis-sqlite`, `pgvis-router`, `pgvis-mcp`, `pgvis-lib` (`Builder` facade), `pgvis-server` (`pgvis` CLI).
- Run unit + SQLite + CLI tests: `nix develop -c cargo test --lib --workspace && nix develop -c cargo test --test integration -p pgvis-sqlite && nix develop -c cargo test --bin pgvis -p pgvis-server`.
- Website (`website/`): Astro + Starlight (`cd website && nix develop .. -c npm run build`).
