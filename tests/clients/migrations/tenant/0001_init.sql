-- Migration 0001_init of the schema "tenant" (SQLite), written by `hex db generate`.
-- It may be edited, for instance to fill a table.

create table "projects" (
  "id" integer not null primary key,
  "title" text not null
);
insert into "projects" ("title") values ('template');
