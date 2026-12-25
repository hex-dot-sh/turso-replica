-- Migration 0001_init of the schema "tenant" (SQLite), written by `hex db generate`.
-- It may be edited, for instance to fill a table.

create table "notes" (
  "id" integer not null primary key,
  "title" text not null
);
