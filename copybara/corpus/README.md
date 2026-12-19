# Corpus

- One recorded request per file, named `NNN-<slug>.json`.
- Fields per file: `method`, `path`, `body`; header names only. Bearer tokens are supplied by the environment at run time, never stored in corpus files.
- Minimum coverage: one request per matrix row whose reference column is `yes`, plus four error paths: missing bearer token, malformed JSON body, unknown route, v1 body on `/allowed`.
- Corpus files hold synthetic tenant/user/action ids only. Never copy production data or real Permit keys into the corpus.
- Done signal: `ls copybara/corpus/*.json | wc -l` is greater than or equal to the `yes`-row count plus four, and every file validates against the field list above.
