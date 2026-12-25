# pointsman

A config-driven CloudEvents router in one binary. Its design is in `docs/design.md`; the
platform's documents are at <https://marshalyard.github.io/docs/>.

**Before you edit any file, however small the change, invoke the `marshalyard:change-code` skill.**
If you do not have it, follow the rules below.

## Checks

Run these before every commit:

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Rules

- `main` changes only through a pull request. A person approves every merge.
- Each change also has a pull request in `marshalyard/docs` that adds an entry to
  `src/changes/pointsman.md`. The two link to each other; the docs one is merged second.
- `README.md` and `docs/` change in the same pull request as the code they describe.
- A change in behaviour comes with a test.
- Stay in scope: "Not goals" in `README.md`. Ask before adding a dependency.
- No AI attribution lines in commits or pull requests.

## Working

- One task per session. Write decisions into the documents, not only the conversation.
- Search before reading whole files.
