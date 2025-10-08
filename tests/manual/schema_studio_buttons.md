# Manual QA – Schema-Studio export/regenerate button gating

## Purpose

Ensure the Regenerate and Export actions remain unavailable until a schema is loaded and that they are disabled again whenever the view is cleared.

## Setup

1. In one terminal, launch the dev server:
   ```bash
   flask --app app run
   ```
2. Open http://localhost:5000/schema-studio/ in a browser.

## Verification steps

1. **Initial state** – With the page freshly loaded and no schema selected, confirm the Regenerate and Export buttons appear disabled and are not clickable.
2. **After loading a schema** – Paste `https://json.schemastore.org/address` into the URL field and press **Load**. Wait for the schema tree to render, then confirm both buttons become enabled.
3. **Clearing the view on a failed load** – Enter an obviously invalid URL such as `https://invalid.invalid/schema.json` and press **Load**. The UI should clear, show an error status, and both buttons should return to a disabled state.
4. **Re-loading success** – Paste the valid URL again and press **Load**. Confirm the buttons enable once more after the schema renders.

## Expected results

- Steps 1 and 3 show both buttons disabled.
- Steps 2 and 4 show both buttons enabled.
