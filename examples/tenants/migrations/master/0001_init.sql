-- Migration 0001_init of the schema "master" (SQLite), written by `hex db generate`.
-- It may be edited, for instance to fill a table.

create table "tenants" (
  "name" text not null primary key,
  "company" text not null
);
