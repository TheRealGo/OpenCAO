# Offline dashboard browser check

From the checkout root, use Node 22.19.0 and a temporary directory on a
runner with Chromium system libraries and Japanese fonts. Provision once
(network required for installation only).

```sh
deps=$(mktemp -d)
export NODE_PATH="$deps/node_modules" PLAYWRIGHT_BROWSERS_PATH="$deps/browsers"
npm install --prefix "$deps" --no-save --no-package-lock --ignore-scripts --no-audit --no-fund playwright@1.56.1
"$NODE_PATH/.bin/playwright" install --only-shell chromium
node tests/dashboard_browser.mjs
```

For pre-provisioned offline runs, set NODE_PATH to the temporary node_modules
and CHROME to the absolute headless shell path, then run only the node command.
The test uses synthetic snapshots, mocked fetch and events, and offline pages.
At 320 and 1100 px it checks layout, keyboard selection across a sync,
cancellation and the exact batch payload. A failed assertion exits nonzero.
One browser job runs alongside pytest. Both required test jobs reject any
non-success result from either prerequisite.

The incremental renderer must also preserve focus and backward text selection.
The same browser runs the existing goal cleanup suite, including stale and
disabled candidates, cancellation and the selected-only finish payload.
Run tests/dashboard_delta.mjs separately for burst, timeout and retry diagnostics.
