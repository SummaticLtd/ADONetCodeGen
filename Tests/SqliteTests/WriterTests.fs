module SqliteTests.WriterTests

open System.IO
open ADONetCodeGen.Sqlite
open SimpleTests

let private generatedCodeIsUpToDate =
    Test.Sync("generatedCodeIsUpToDate", fun () ->
        let path(file: string) = Path.Combine(__SOURCE_DIRECTORY__, file)
        let migrations = Directory.GetFiles(path "migrations", "*.sql") |> Array.sortBy(fun f -> int(Path.GetFileNameWithoutExtension f)) |> Array.map File.ReadAllText
        let lines = Writer.getGeneratedFileLines(File.ReadAllText(path "schema.sql"), migrations, File.ReadAllText(path "queries.sql"), "GeneratedSqlite")
        if Seq.toArray lines <> File.ReadAllLines(path "Generated.fs") then
            File.WriteAllLines(path "Generated.fs", lines)
            Assert.Fail "The generated code was out of date. It has now been updated. Commit the change and re-run.")

let private schema = "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT;"

let private rejects(name: string, schema: string, queries: string, expected: string) =
    Test.Sync("rejects " + name, fun () ->
        let message =
            try
                Writer.getGeneratedFileLines(schema, [], queries, "N") |> ignore
                "nothing"
            with e -> e.Message
        if not (message.Contains expected) then Assert.Fail $"Expected '{expected}', but got '{message}'")

let WriterTestList =
    TestList("WriterTests",
        [
            generatedCodeIsUpToDate
            rejects("a misspelt column", schema, "-- Q()\nSELECT nam FROM t", "Query Q: no such column: nam")
            rejects("an undeclared input", schema, "-- Q()\nSELECT name FROM t WHERE id = @id", "Input @id is not declared")
            rejects("an unused input", schema, "-- Q(@id INTEGER)\nSELECT name FROM t", "Input @id is not used")
            rejects("an undeclared computed output", schema, "-- Q()\nSELECT count(*) AS n FROM t", "Output n is computed")
            rejects("a wrongly declared output", schema, "-- Q() -> (name INTEGER)\nSELECT name FROM t", "Output name is declared Integer, but is Text")
            rejects("an output that isn't returned", schema, "-- Q() -> (n INTEGER)\nSELECT name FROM t", "Output n is not returned")
            rejects("*", schema, "-- Q()\nSELECT * FROM t", "List the columns")
            rejects("two statements", schema, "-- Q()\nDELETE FROM t; DELETE FROM t", "one statement")
            rejects("a table that isn't strict", "CREATE TABLE t (id INTEGER)", "", "must be STRICT")
        ])
