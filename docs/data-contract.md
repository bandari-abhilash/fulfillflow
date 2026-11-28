# Event contract

Every event has `event_id`, `event_type`, `entity_id`, timezone-aware `occurred_at`, `schema_version`, and `payload`. IDs are stable UUIDv5 values derived from business event identity, not ingestion time.

Schema v1 is supported indefinitely by the demo. V2 adds `source_region` to the envelope and `currency` to financial payloads. Readers default absent values to `unknown` and `USD`; writers emit v2 only after compatibility tests pass. Removing or changing a field's meaning requires a new major contract/topic.

Rejected rows use `MALFORMED_RECORD`, `MISSING_REQUIRED_FIELD`, `INVALID_BUSINESS_VALUE`, `INVALID_ACCEPTED_VALUE`, or `UNKNOWN_CUSTOMER`. Original bytes remain in quarantine.
