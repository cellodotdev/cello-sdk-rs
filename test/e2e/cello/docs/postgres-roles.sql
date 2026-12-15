-- Grants for the runtime role of the orchestrator. The migrator role (the one that runs `orchestrator migrate up`)
-- owns the schema; the runtime role needs no DDL. One role for both is allowed: then run no script.
--
--   psql -v app=<runtime role> -v migrator=<role that runs migrate up> -v schema=public -f docs/postgres-roles.sql
--
-- Run it as the migrator, or as a superuser, after the first `migrate up`. LISTEN/NOTIFY and advisory locks need no grants.
GRANT USAGE ON SCHEMA :"schema" TO :"app";
-- audit_records (ADR-0017) needs INSERT, SELECT and DELETE for the runtime role; this grant covers it, and a trigger
-- refuses UPDATE whatever the grant says. Do not make the runtime role the owner of the table.
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA :"schema" TO :"app";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA :"schema" TO :"app";
ALTER DEFAULT PRIVILEGES FOR ROLE :"migrator" IN SCHEMA :"schema" GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO :"app";
ALTER DEFAULT PRIVILEGES FOR ROLE :"migrator" IN SCHEMA :"schema" GRANT USAGE, SELECT ON SEQUENCES TO :"app";
