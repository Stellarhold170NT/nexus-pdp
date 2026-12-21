# Live adapter interface

Implement golden.sh for the reference and rebuild.sh for the candidate. Each receives one corpus path as its last argument. Run every action and probe against the assigned instance. Exit nonzero on transport, fixture or observation failure. Never read expected results as observations. Emit exactly one JSON object on stdout with steps, an ordered list of objects with name and pieces. No raw payloads, credentials or private identifiers.

Use one step per observable phase. Each pieces map has string values for status, header_names (canonical sorted names), content_type and body_sha16 (first 16 lowercase hex digits of SHA-256 over canonical response bytes). For successful responses add all fields in coverage.json. For multi-phase cases also include ready and state_sha16 from an external read-back. Encode meaningful absence explicitly, for example absent. Preserve ordered decisions, semantic headers and timing boundaries. Include more fields in the manifest before asserting additional claims. Record normalization rules and their tests. Unknown, missing, duplicate or reordered phases and undeclared pieces fail.

Capture each live adapter independently. The compare step consumes the validated snapshots from this same run, without repeating side effects. The reviewer must inspect instance provenance and fixture isolation.
