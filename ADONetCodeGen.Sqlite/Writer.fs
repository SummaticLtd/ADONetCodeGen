module ADONetCodeGen.Sqlite.Writer

open System.Collections.Immutable
open ADONetCodeGen.Sqlite.Analysis

let private keywords =
    Set.ofSeq(
        ("abstract and as assert base begin class const default delegate do done downcast downto elif else end exception extern false finally fixed for fun function global if in inherit inline interface internal lazy let match member module mutable namespace new not null of open or override private public rec return select static struct then to true try type upcast use val void when while with yield "
         + "checked component constraint include mixin parallel process protected pure sealed tailcall trait virtual sig").Split ' ')

let private ident(name: string) = if keywords.Contains name then "``" + name + "``" else name

let private literal(s: string) =
    "\"" + s.Replace("\r", "").Replace("\\", "\\\\").Replace("\"", "\\\"").Replace("\n", "\\n") + "\""

let private typeName(t: NamedType) =
    let name =
        match t.SqlType with
        | SqlType.Integer -> "int64"
        | SqlType.Real -> "double"
        | SqlType.Text -> "string"
        | SqlType.Blob -> "byte[]"
    if t.Nullable then name + " voption" else name

let private typed(t: NamedType) = ident t.Name + ": " + typeName t

let private read(i: int, t: NamedType) =
    let value =
        match t.SqlType with
        | SqlType.Integer -> $"reader.GetInt64 {i}"
        | SqlType.Real -> $"reader.GetDouble {i}"
        | SqlType.Text -> $"reader.GetString {i}"
        | SqlType.Blob -> $"reader.GetFieldValue<byte[]> {i}"
    if t.Nullable then $"(if reader.IsDBNull {i} then ValueNone else ValueSome({value}))" else value

let private rowType(columns: NamedType list) =
    [
        "    [<Sealed>]"
        "    type Output(" + (columns |> List.map typed |> String.concat ", ") + ") ="
        for c in columns do $"        member _.{ident c.Name} = {ident c.Name}"
    ]

let private command(sql: string, inputs: NamedType list) =
    [
        $"        use command' = conn'.CreateCommand(CommandText = {literal sql})"
        for i in inputs do
            let value = if i.Nullable then $"(match {ident i.Name} with ValueSome x -> box x | ValueNone -> box DBNull.Value)" else ident i.Name
            $"        command'.Parameters.AddWithValue(\"@{i.Name}\", {value}) |> ignore"
    ]

/// The generated names ending in ' can't clash with an input's
let private signature(name: string, inputs: NamedType list, returned: string) =
    let parameters = "conn': SqliteConnection" :: (inputs |> List.map typed) |> String.concat ", "
    $"    let {name}({parameters}): {returned} ="

let private select(name: string, sql: string, inputs: NamedType list, columns: NamedType list) =
    [
        signature(name, inputs, "ImmutableArray<Output>")
        yield! command(sql, inputs)
        "        use reader = command'.ExecuteReader()"
        "        let rows = ImmutableArray.CreateBuilder<Output>()"
        "        while reader.Read() do"
        "            rows.Add(Output(" + (columns |> List.mapi(fun i c -> read(i, c)) |> String.concat ", ") + "))"
        "        rows.ToImmutable()"
    ]

let private nonQuery(name: string, sql: string, inputs: NamedType list) =
    [
        "    /// Returns the number of rows changed"
        signature(name, inputs, "int")
        yield! command(sql, inputs)
        "        command'.ExecuteNonQuery()"
    ]

let private insert(table: Table) =
    let inputs = table.Inserted
    let names = inputs |> List.map(fun c -> $"\"{c.Name}\"") |> String.concat ", "
    let values = inputs |> List.map(fun c -> "@" + c.Name) |> String.concat ", "
    let sql = $"INSERT INTO \"{table.Name}\" " + (if inputs.IsEmpty then "DEFAULT VALUES" else $"({names}) VALUES ({values})")
    match table.RowId with
    | ValueSome id ->
        [
            $"    /// Returns its {id}"
            signature("insert", inputs, "int64")
            yield! command($"{sql} RETURNING \"{id}\"", inputs)
            "        use reader = command'.ExecuteReader()"
            "        reader.Read() |> ignore"
            "        reader.GetInt64 0"
        ]
    | ValueNone ->
        [
            signature("insert", inputs, "unit")
            yield! command(sql, inputs)
            "        command'.ExecuteNonQuery() |> ignore"
        ]

let private moduleLines(name: string, body: string list) =
    [ ""; "[<RequireQualifiedAccess>]"; $"module {ident name} ="; yield! body ]

/// Version 1 is the schema before any migration, and 0 is an empty database
let private schemaModule(schemaSql: string, migrations: string list) =
    let latest = migrations.Length + 1
    moduleLines("Schema", [
        "    let private execute(conn': SqliteConnection, sql: string) ="
        "        use command' = conn'.CreateCommand(CommandText = sql)"
        "        command'.ExecuteNonQuery() |> ignore"
        "    let private pragma(conn': SqliteConnection, name: string) ="
        "        use command' = conn'.CreateCommand(CommandText = \"PRAGMA \" + name)"
        "        use reader = command'.ExecuteReader()"
        "        reader.Read() |> ignore"
        "        reader.GetInt32 0"
        "    /// Creates the tables in an empty database, or runs the migrations that an older one hasn't had"
        "    let update(conn': SqliteConnection): unit ="
        "        let migrations: string[] = [|"
        for m in migrations do "            " + literal m
        "        |]"
        "        // Otherwise a migration that replaces a table would delete the rows that refer to it"
        "        let foreignKeys = pragma(conn', \"foreign_keys\")"
        "        execute(conn', \"PRAGMA foreign_keys = 0\")"
        "        try"
        "            use transaction = conn'.BeginTransaction()"
        "            let version = pragma(conn', \"user_version\")"
        $"            if version = 0 then execute(conn', {literal schemaSql})"
        "            else for i in version .. migrations.Length do execute(conn', migrations.[i - 1])"
        $"            if version < {latest} then execute(conn', \"PRAGMA user_version = {latest}\")"
        "            transaction.Commit()"
        "        finally execute(conn', \"PRAGMA foreign_keys = \" + string foreignKeys)"
    ])

/// F# for a schema of STRICT tables, the migrations that led to it, oldest first, and queries against it. The README gives the form of the queries.
let getGeneratedFileLines(schemaSql: string, migrations: string seq, queriesSql: string, generatedNamespace: string) =
    let schema = Schema.Read(schemaSql, queriesSql)
    ImmutableArray.CreateRange [
        "// This code is auto-generated"
        $"namespace {generatedNamespace}"
        ""
        "open System"
        "open System.Collections.Immutable"
        "open Microsoft.Data.Sqlite"
        yield! schemaModule(schemaSql, List.ofSeq migrations)
        for table in schema.Tables do
            let columns = table.Columns |> List.map _.Value
            let names = columns |> List.map(fun c -> $"\"{c.Name}\"") |> String.concat ", "
            yield! moduleLines(table.Name, rowType columns @ select("all", $"SELECT {names} FROM \"{table.Name}\"", [], columns) @ insert table)
        for query in schema.Queries do
            yield! moduleLines(
                query.Name,
                match query.Outputs with
                | [] -> nonQuery("run", query.Sql, query.Inputs)
                | outputs -> rowType outputs @ select("run", query.Sql, query.Inputs, outputs))
    ]
