# Scenario inputs

GLM supplies one UTF-8 JSON file per reviewed scenario. Use three-digit matrix number, hyphen, scenario and .json. Register every additional scenario in ../coverage.json. Rows without live reference measurements block acceptance. Keep only JSON and this README in the corpus.

Required fields are method, path, body, auth (provided or absent), scenario and expect. Supply credentials only at runtime. For malformed JSON use raw=true and a body string. Use setup for synthetic fixtures and the repeatable sequence of operations. Each ordered expect entry contains name and numeric status plus expected semantic pieces such as decision. The default phase is request. Lifecycle phases come from the manifest. Distinguish stimuli through actual requests and setup, never cosmetic labels.

Place sanitized observations in copybara/reference.json with digest (sha256: plus 64 lowercase hex digits) and observations keyed by file stem. Each entry contains input_sha256 (hex over exact file bytes), evidence (array of at least two distinct reviewable run IDs) and wire (the actual reference checkpoint object). Hash inputs on Linux with LF endings. See docs/COPYBARA-PLAN.md for the observation protocol.
