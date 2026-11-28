-- Runs once on first start of an empty volume. Schema migrations for the vigil
-- database are owned by the services (EF Core migrations from Phase 3).
-- The litellm database is reserved for LiteLLM spend tracking (enabled in Phase 9).
CREATE DATABASE litellm;
