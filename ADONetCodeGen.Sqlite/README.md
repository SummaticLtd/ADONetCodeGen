# ADONetCodeGen.Sqlite

Generates typed F# from a SQLite schema and queries. The generated code needs only `Microsoft.Data.Sqlite`, and works under Native AOT.

```fsharp
ADONetCodeGen.Sqlite.Writer.getGeneratedFileLines(schemaSql, migrations, queriesSql, "MyApp.Db")
```

Generation fails if a query doesn't match the schema.

## Schema

The SQL that creates the tables, which must be `STRICT`.

Each table gets a module with an `Output` type, `all` and `insert`. `insert` leaves out an `INTEGER PRIMARY KEY`, which SQLite assigns, and returns it.

## Migrations

To change a released schema, change its SQL and add the SQL that takes the previous version to the new one to the end of `migrations`:

```sql
ALTER TABLE event ADD COLUMN score REAL;
```

Call `Schema.update` when opening a database. It creates the tables in a new one, and runs the migrations that an older one hasn't had. The version is kept in `PRAGMA user_version`.

Don't change or remove a released migration. Nothing checks that the migrations lead to the schema.

## Queries

Each query follows a header with its name and inputs:

```sql
-- EventsSince(@child INTEGER, @since INTEGER)
SELECT item, time FROM event WHERE child = @child AND time > @since;

-- CountByItem(@child INTEGER) -> (count INTEGER, best REAL NULL)
SELECT item, count(*) AS count, max(score) AS best FROM event WHERE child = @child GROUP BY item;
```

```fsharp
let rows = EventsSince.run(conn, child, since)
```

- Computed outputs are declared after `->`, as SQLite doesn't know their types.
- Types are not null unless followed by `NULL`.
- Other outputs take their types from the schema. They are nullable if the query has an outer join, a second `SELECT` or an aggregate without `GROUP BY`, or the schema has a view, unless declared after `->`.
- Input types, and the types of computed outputs, are not checked against the query.
