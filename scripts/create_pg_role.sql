-- NewsFeeder: DBA script that creates the PostgreSQL role the optional backend connects as. Idempotent.
--
-- Run as a role that may create roles (and databases). `newsfeeder db prepare` never creates the role. From the shell:
--
--   psql -X -h HOST -U postgres -d postgres \
--        -v role=newsfeeder -v dbname=newsfeeder -v set_password=1 \
--        -f scripts/create_pg_role.sql
--
-- Variables (psql -v NAME=VALUE):
--   role            required  name of the login role NewsFeeder uses
--   dbname          required  database it connects to (created, owned by the current user, if missing)
--   set_password    optional  any value: prompt for the role's password (hidden, sent already hashed). Never put the
--                             password in a variable, a file or the command line; the script never contains one.
--   skip_create_db  optional  any value: do not create the database, it must already exist
--   connlimit       optional  CONNECTION LIMIT of the role (default 20)
--
-- What NewsFeeder needs, from src/newsfeeder/pgdb.py and pgstore.py:
--   * LOGIN and CONNECT on the database.
--   * CREATE on the database: it runs CREATE SCHEMA IF NOT EXISTS for its own schema, then creates its tables, GIN index,
--     generated tsvector column and the function nf_norm inside it, and owns them.
--   * Advisory locks need no privilege. No extension is used (tsvector is built in).
--   * Nothing else: not superuser, not CREATEDB/CREATEROLE/REPLICATION/BYPASSRLS, no rights on other databases.

\set ON_ERROR_STOP on
\set QUIET on

\if :{?role}
\else
  \echo 'error: pass -v role=NAME'
  \quit
\endif
\if :{?dbname}
\else
  \echo 'error: pass -v dbname=NAME'
  \quit
\endif
\if :{?connlimit}
\else
  \set connlimit 20
\endif

-- 1. the role: created if missing, attributes (re)asserted every run; no password here
SELECT format('CREATE ROLE %I', :'role')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT %s',
              :'role', (:'connlimit')::int) \gexec

-- 2. the database (not inside a transaction, hence \gexec) and the role's rights on it
\if :{?skip_create_db}
\else
  SELECT format('CREATE DATABASE %I', :'dbname')
   WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'dbname') \gexec
\endif
SELECT format('GRANT CONNECT, CREATE ON DATABASE %I TO %I', :'dbname', :'role') \gexec

-- 3. password, only when asked: psql prompts without echo and sends a hash, so it is in no file, variable or log
\if :{?set_password}
  \password :role
\endif

\unset QUIET
\echo 'done: role' :role 'can connect to' :dbname 'and create its own schema there.'
\echo 'Next, on the NewsFeeder host: newsfeeder db use postgres --dsn-stdin   (the string is read from stdin, never argv)'
\echo '  newsfeeder db test'
