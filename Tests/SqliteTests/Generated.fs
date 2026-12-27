// This code is auto-generated
namespace GeneratedSqlite

open System
open System.Collections.Immutable
open Microsoft.Data.Sqlite

[<RequireQualifiedAccess>]
module Schema =
    let private execute(conn': SqliteConnection, sql: string) =
        use command' = conn'.CreateCommand(CommandText = sql)
        command'.ExecuteNonQuery() |> ignore
    let private pragma(conn': SqliteConnection, name: string) =
        use command' = conn'.CreateCommand(CommandText = "PRAGMA " + name)
        use reader = command'.ExecuteReader()
        reader.Read() |> ignore
        reader.GetInt32 0
    /// Creates the tables in an empty database, or runs the migrations that an older one hasn't had
    let update(conn': SqliteConnection): unit =
        let migrations: string[] =
            [|
                "ALTER TABLE event ADD COLUMN score REAL;\n"
                "-- Names became required, which SQLite can't change in place\nCREATE TABLE new_child (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT;\nINSERT INTO new_child SELECT id, coalesce(name, '') FROM child;\nDROP TABLE child;\nALTER TABLE new_child RENAME TO child;\n"
            |]
        // Otherwise a migration that replaces a table would delete the rows that refer to it
        let foreignKeys = pragma(conn', "foreign_keys")
        execute(conn', "PRAGMA foreign_keys = 0")
        try
            use transaction = conn'.BeginTransaction()
            let version = pragma(conn', "user_version")
            if version = 0 then execute(conn', "CREATE TABLE child (\n    id INTEGER PRIMARY KEY,\n    name TEXT NOT NULL\n) STRICT;\n\nCREATE TABLE event (\n    id INTEGER PRIMARY KEY,\n    child INTEGER NOT NULL REFERENCES child(id),\n    time INTEGER NOT NULL,\n    item TEXT NOT NULL,\n    score REAL,\n    payload BLOB,\n    -- A keyword in both languages\n    \"end\" INTEGER,\n    minute INTEGER NOT NULL GENERATED ALWAYS AS (time / 60)\n) STRICT;\n\nCREATE TABLE setting (\n    key TEXT PRIMARY KEY,\n    value TEXT NOT NULL\n) STRICT, WITHOUT ROWID;\n")
            else for i in version .. migrations.Length do execute(conn', migrations.[i - 1])
            if version < 3 then execute(conn', "PRAGMA user_version = 3")
            transaction.Commit()
        finally execute(conn', "PRAGMA foreign_keys = " + string foreignKeys)

[<RequireQualifiedAccess>]
module child =
    [<Sealed>]
    type Output(id: int64, name: string) =
        member _.id = id
        member _.name = name
    let all(conn': SqliteConnection): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "SELECT \"id\", \"name\" FROM \"child\"")
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output(reader.GetInt64 0, reader.GetString 1))
        rows.ToImmutable()
    /// Returns its id
    let insert(conn': SqliteConnection, name: string): int64 =
        use command' = conn'.CreateCommand(CommandText = "INSERT INTO \"child\" (\"name\") VALUES (@name) RETURNING \"id\"")
        command'.Parameters.AddWithValue("@name", name) |> ignore
        use reader = command'.ExecuteReader()
        reader.Read() |> ignore
        reader.GetInt64 0

[<RequireQualifiedAccess>]
module event =
    [<Sealed>]
    type Output(id: int64, child: int64, time: int64, item: string, score: double voption, payload: byte[] voption, ``end``: int64 voption, minute: int64) =
        member _.id = id
        member _.child = child
        member _.time = time
        member _.item = item
        member _.score = score
        member _.payload = payload
        member _.``end`` = ``end``
        member _.minute = minute
    let all(conn': SqliteConnection): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "SELECT \"id\", \"child\", \"time\", \"item\", \"score\", \"payload\", \"end\", \"minute\" FROM \"event\"")
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output(reader.GetInt64 0, reader.GetInt64 1, reader.GetInt64 2, reader.GetString 3, (if reader.IsDBNull 4 then ValueNone else ValueSome(reader.GetDouble 4)), (if reader.IsDBNull 5 then ValueNone else ValueSome(reader.GetFieldValue<byte[]> 5)), (if reader.IsDBNull 6 then ValueNone else ValueSome(reader.GetInt64 6)), reader.GetInt64 7))
        rows.ToImmutable()
    /// Returns its id
    let insert(conn': SqliteConnection, child: int64, time: int64, item: string, score: double voption, payload: byte[] voption, ``end``: int64 voption): int64 =
        use command' = conn'.CreateCommand(CommandText = "INSERT INTO \"event\" (\"child\", \"time\", \"item\", \"score\", \"payload\", \"end\") VALUES (@child, @time, @item, @score, @payload, @end) RETURNING \"id\"")
        command'.Parameters.AddWithValue("@child", child) |> ignore
        command'.Parameters.AddWithValue("@time", time) |> ignore
        command'.Parameters.AddWithValue("@item", item) |> ignore
        command'.Parameters.AddWithValue("@score", (match score with ValueSome x -> box x | ValueNone -> box DBNull.Value)) |> ignore
        command'.Parameters.AddWithValue("@payload", (match payload with ValueSome x -> box x | ValueNone -> box DBNull.Value)) |> ignore
        command'.Parameters.AddWithValue("@end", (match ``end`` with ValueSome x -> box x | ValueNone -> box DBNull.Value)) |> ignore
        use reader = command'.ExecuteReader()
        reader.Read() |> ignore
        reader.GetInt64 0

[<RequireQualifiedAccess>]
module setting =
    [<Sealed>]
    type Output(key: string, value: string) =
        member _.key = key
        member _.value = value
    let all(conn': SqliteConnection): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "SELECT \"key\", \"value\" FROM \"setting\"")
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output(reader.GetString 0, reader.GetString 1))
        rows.ToImmutable()
    let insert(conn': SqliteConnection, key: string, value: string): unit =
        use command' = conn'.CreateCommand(CommandText = "INSERT INTO \"setting\" (\"key\", \"value\") VALUES (@key, @value)")
        command'.Parameters.AddWithValue("@key", key) |> ignore
        command'.Parameters.AddWithValue("@value", value) |> ignore
        command'.ExecuteNonQuery() |> ignore

[<RequireQualifiedAccess>]
module EventsSince =
    [<Sealed>]
    type Output(item: string, time: int64, score: double voption) =
        member _.item = item
        member _.time = time
        member _.score = score
    let run(conn': SqliteConnection, child: int64, since: int64): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "SELECT item, time, score FROM event\nWHERE child = @child AND time > @since\nORDER BY time;")
        command'.Parameters.AddWithValue("@child", child) |> ignore
        command'.Parameters.AddWithValue("@since", since) |> ignore
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output(reader.GetString 0, reader.GetInt64 1, (if reader.IsDBNull 2 then ValueNone else ValueSome(reader.GetDouble 2))))
        rows.ToImmutable()

[<RequireQualifiedAccess>]
module CountByItem =
    [<Sealed>]
    type Output(item: string, count: int64, best: double voption) =
        member _.item = item
        member _.count = count
        member _.best = best
    let run(conn': SqliteConnection, child: int64): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "SELECT item, count(*) AS count, max(score) AS best FROM event\nWHERE child = @child\nGROUP BY item\nORDER BY item;")
        command'.Parameters.AddWithValue("@child", child) |> ignore
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output(reader.GetString 0, reader.GetInt64 1, (if reader.IsDBNull 2 then ValueNone else ValueSome(reader.GetDouble 2))))
        rows.ToImmutable()

[<RequireQualifiedAccess>]
module ChildrenWithEvents =
    [<Sealed>]
    type Output(name: string, item: string voption) =
        member _.name = name
        member _.item = item
    let run(conn': SqliteConnection): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "SELECT c.name, e.item FROM child c LEFT JOIN event e ON e.child = c.id ORDER BY c.id;")
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output(reader.GetString 0, (if reader.IsDBNull 1 then ValueNone else ValueSome(reader.GetString 1))))
        rows.ToImmutable()

[<RequireQualifiedAccess>]
module LatestEvent =
    [<Sealed>]
    type Output(item: string voption, time: int64 voption) =
        member _.item = item
        member _.time = time
    let run(conn': SqliteConnection): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "SELECT item, max(time) AS time FROM event;")
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output((if reader.IsDBNull 0 then ValueNone else ValueSome(reader.GetString 0)), (if reader.IsDBNull 1 then ValueNone else ValueSome(reader.GetInt64 1))))
        rows.ToImmutable()

[<RequireQualifiedAccess>]
module SetScore =
    /// Returns the number of rows changed
    let run(conn': SqliteConnection, id: int64, score: double voption): int =
        use command' = conn'.CreateCommand(CommandText = "UPDATE event SET score = @score WHERE id = @id;")
        command'.Parameters.AddWithValue("@id", id) |> ignore
        command'.Parameters.AddWithValue("@score", (match score with ValueSome x -> box x | ValueNone -> box DBNull.Value)) |> ignore
        command'.ExecuteNonQuery()

[<RequireQualifiedAccess>]
module DeleteEvents =
    [<Sealed>]
    type Output(id: int64) =
        member _.id = id
    let run(conn': SqliteConnection, child: int64): ImmutableArray<Output> =
        use command' = conn'.CreateCommand(CommandText = "DELETE FROM event WHERE child = @child RETURNING id;")
        command'.Parameters.AddWithValue("@child", child) |> ignore
        use reader = command'.ExecuteReader()
        let rows = ImmutableArray.CreateBuilder<Output>()
        while reader.Read() do
            rows.Add(Output(reader.GetInt64 0))
        rows.ToImmutable()
