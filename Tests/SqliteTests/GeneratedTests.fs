module SqliteTests.GeneratedTests

open GeneratedSqlite
open Microsoft.Data.Sqlite
open SimpleTests

let private test(name: string, run: SqliteConnection -> unit) =
    Test.Sync(name, fun () ->
        use conn = new SqliteConnection("Data Source=:memory:")
        conn.Open()
        Schema.update conn
        run conn)

let private addEvent(conn: SqliteConnection, child: int64, time: int64, item: string, score: double voption) =
    event.insert(conn, child, time, item, score, ValueNone, ValueNone)

let GeneratedTestList =
    TestList("GeneratedTests",
        [
            test("every type is read back as inserted", fun conn ->
                let child = child.insert(conn, "Ann")
                let id = event.insert(conn, child, 120L, "a", ValueSome 0.5, ValueSome [| 1uy; 2uy |], ValueSome 7L)
                event.insert(conn, child, 180L, "b", ValueNone, ValueNone, ValueNone) |> ignore
                let rows = event.all conn
                Assert.Equal(id, rows.[0].id)
                Assert.Equal(2L, rows.[0].minute)
                Assert.Equal(ValueSome 0.5, rows.[0].score)
                Assert.Equal(ValueSome 7L, rows.[0].``end``)
                Assert.Equal("1,2", rows.[0].payload.Value |> Seq.map string |> String.concat ",")
                Assert.Equal(true, rows.[1].score.IsNone && rows.[1].payload.IsNone))
            Test.Sync("an older database is migrated once, keeping its rows", fun () ->
                use conn = new SqliteConnection("Data Source=:memory:;Foreign Keys=True")
                conn.Open()
                use old =
                    conn.CreateCommand(
                        CommandText = "CREATE TABLE child (id INTEGER PRIMARY KEY, name TEXT) STRICT;
                            CREATE TABLE event (id INTEGER PRIMARY KEY, child INTEGER NOT NULL REFERENCES child(id) ON DELETE CASCADE, time INTEGER NOT NULL, item TEXT NOT NULL, payload BLOB, \"end\" INTEGER, minute INTEGER NOT NULL GENERATED ALWAYS AS (time / 60)) STRICT;
                            INSERT INTO child VALUES (1, NULL); INSERT INTO event (child, time, item) VALUES (1, 60, 'a');
                            PRAGMA user_version = 1")
                old.ExecuteNonQuery() |> ignore
                Schema.update conn
                Schema.update conn
                Assert.Equal("", (child.all conn |> Seq.exactlyOne).name)
                let event = event.all conn |> Seq.exactlyOne
                Assert.Equal(("a", ValueNone), (event.item, event.score)))
            test("a table without a row id", fun conn ->
                setting.insert(conn, "k", "v")
                Assert.Equal("v", (setting.all conn).[0].value))
            test("queries use their inputs", fun conn ->
                let a, b = child.insert(conn, "Ann"), child.insert(conn, "Bob")
                let first = addEvent(conn, a, 1L, "x", ValueSome 1.)
                addEvent(conn, a, 2L, "x", ValueSome 3.) |> ignore
                addEvent(conn, b, 3L, "y", ValueNone) |> ignore
                Assert.Equal(2L, (EventsSince.run(conn, a, 1L)) |> Seq.exactlyOne |> _.time)
                let counted = CountByItem.run(conn, a) |> Seq.exactlyOne
                Assert.Equal(("x", 2L, ValueSome 3.), (counted.item, counted.count, counted.best))
                Assert.Equal(1, SetScore.run(conn, first, ValueNone))
                Assert.Equal(true, (event.all conn).[0].score.IsNone)
                Assert.Equal(2, DeleteEvents.run(conn, a).Length)
                Assert.Equal(1, (event.all conn).Length))
            test("a left join and an aggregate add nulls", fun conn ->
                child.insert(conn, "Ann") |> ignore
                Assert.Equal(ValueNone, (ChildrenWithEvents.run conn).[0].item)
                Assert.Equal(ValueNone, (LatestEvent.run conn).[0].item))
        ])
