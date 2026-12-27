module internal ADONetCodeGen.Sqlite.Analysis

open System
open System.Text.RegularExpressions
open Microsoft.Data.Sqlite
open SQLitePCL

[<Struct; RequireQualifiedAccess>]
type SqlType =
    | Integer
    | Real
    | Text
    | Blob
    static member Parse(name: string) =
        match name.ToUpperInvariant() with
        | "INTEGER" | "INT" -> Integer
        | "REAL" -> Real
        | "TEXT" -> Text
        | "BLOB" -> Blob
        | _ -> failwith $"Unsupported type '{name}': use INTEGER, REAL, TEXT or BLOB"

[<Sealed>]
type NamedType(name: string, sqlType: SqlType, nullable: bool) =
    do if not (Regex.IsMatch(name, @"^[A-Za-z_]\w*$")) then failwith $"'{name}' is not an identifier: name it with AS"
    member _.Name = name
    member _.SqlType = sqlType
    member _.Nullable = nullable

[<Sealed>]
type Column(value: NamedType, isGenerated: bool) =
    member _.Value = value
    /// Computed from other columns, so not inserted
    member _.IsGenerated = isGenerated

[<Sealed>]
type Table(name: string, columns: Column list, rowId: string voption) =
    member _.Name = name
    member _.Columns = columns
    /// The INTEGER PRIMARY KEY, which SQLite assigns
    member _.RowId = rowId
    member _.Inserted =
        columns |> List.filter(fun c -> not c.IsGenerated && ValueSome c.Value.Name <> rowId) |> List.map _.Value

[<Sealed>]
type Query(name: string, sql: string, inputs: NamedType list, outputs: NamedType list) =
    member _.Name = name
    member _.Sql = sql
    member _.Inputs = inputs
    /// Empty if it returns no rows
    member _.Outputs = outputs

/// A query as written: a header such as -- Name(@input INTEGER, @other TEXT NULL) -> (output REAL), then its SQL
[<Sealed>]
type private QuerySource(name: string, inputs: NamedType list, outputs: NamedType list, sql: string) =
    static let header = Regex(@"^--[ \t]*(\w+)\(([^)\r\n]*)\)(?:[ \t]*->[ \t]*\(([^)\r\n]*)\))?[ \t]*\r?$", RegexOptions.Multiline)
    static let parseType(prefix: string, text: string) =
        let m = Regex.Match(text, "^" + prefix + @"(\w+)\s+(\w+)(\s+NULL)?$", RegexOptions.IgnoreCase)
        if not m.Success then failwith $"Can't read '{text}': write {prefix}name TYPE or {prefix}name TYPE NULL"
        NamedType(m.Groups.[1].Value, SqlType.Parse m.Groups.[2].Value, m.Groups.[3].Success)
    static let parseTypes(prefix: string, text: string) =
        text.Split(',', StringSplitOptions.RemoveEmptyEntries) |> List.ofArray |> List.map(fun part -> parseType(prefix, part.Trim()))
    member _.Name = name
    member _.Inputs = inputs
    member _.DeclaredOutputs = outputs
    member _.Sql = sql
    static member ParseAll(text: string) =
        let headers = header.Matches text |> Seq.toList
        let ends = (headers |> List.map _.Index) @ [ text.Length ]
        if text.Substring(0, ends.Head).Split('\n') |> Seq.exists(fun l -> l.Trim() <> "" && not (l.TrimStart().StartsWith "--")) then
            failwith "There is SQL before the first query's header"
        List.zip headers ends.Tail |> List.map(fun (m, stop) ->
            let start = m.Index + m.Length
            let name = m.Groups.[1].Value
            try QuerySource(name, parseTypes("@", m.Groups.[2].Value), parseTypes("", m.Groups.[3].Value), text.Substring(start, stop - start).Trim())
            with e -> raise(Exception($"Query {name}: {e.Message}", e)))

let private prepare(conn: SqliteConnection, sql: string) =
    let mutable statement = Unchecked.defaultof<sqlite3_stmt>
    let mutable tail = ""
    let db = nonNull conn.Handle
    if raw.sqlite3_prepare_v2(db, sql, &statement, &tail) <> raw.SQLITE_OK then failwith(raw.sqlite3_errmsg(db).utf8_to_string())
    if Regex.Replace(tail, @"--[^\n]*|/\*.*?\*/", "", RegexOptions.Singleline).Trim() <> "" then failwith "A query must be one statement"
    statement

let private isAggregate(conn: SqliteConnection, sql: string) =
    use statement = prepare(conn, "EXPLAIN " + sql)
    let mutable found = false
    while not found && raw.sqlite3_step statement = raw.SQLITE_ROW do
        found <- raw.sqlite3_column_text(statement, 1).utf8_to_string() = "AggFinal"
    found

let private rows<'T>(conn: SqliteConnection, sql: string, read: SqliteDataReader -> 'T) =
    use command = conn.CreateCommand(CommandText = sql)
    use reader = command.ExecuteReader()
    let result = ResizeArray<'T>()
    while reader.Read() do
        result.Add(read reader)
    List.ofSeq result

[<Sealed>]
type Schema private(tables: Table list, queries: Query list) =
    member _.Tables = tables
    member _.Queries = queries

    static member private ReadTable(conn: SqliteConnection, name: string, hasRowId: bool) =
        // Primary keys are never null in strict tables, though SQLite doesn't always say so
        let columns =
            rows(conn, $"SELECT name, type, \"notnull\", pk, hidden FROM pragma_table_xinfo('{name}')", fun r ->
                let isKey = r.GetInt64 3 > 0L
                Column(NamedType(r.GetString 0, SqlType.Parse(r.GetString 1), r.GetInt64 2 = 0L && not isKey), r.GetInt64 4 <> 0L), isKey)
        let rowId =
            match columns |> List.filter snd with
            | [ (key, _) ] when hasRowId && key.Value.SqlType = SqlType.Integer -> ValueSome key.Value.Name
            | _ -> ValueNone
        Table(name, columns |> List.map fst, rowId)

    static member private ReadQuery(conn: SqliteConnection, tables: Table list, hasViews: bool, source: QuerySource) =
        use statement = prepare(conn, source.Sql)
        let used = List.init (raw.sqlite3_bind_parameter_count statement) (fun i -> raw.sqlite3_bind_parameter_name(statement, i + 1).utf8_to_string())
        let declared = source.Inputs |> List.map(fun i -> "@" + i.Name)
        for name in used |> List.except declared do failwith $"Input {name} is not declared"
        for name in declared |> List.except used do failwith $"Input {name} is not used"
        let count(pattern: string) = Regex.Matches(source.Sql, pattern, RegexOptions.IgnoreCase).Count
        if count @"(\b(SELECT|DISTINCT|ALL|RETURNING)\s|\.|,)\s*\*" > 0 then failwith "List the columns instead of *, as a migrated table can have them in another order"
        /// Whether a column could be null though its table forbids it
        let mayAddNulls =
            hasViews
            || count @"\bSELECT\b" > 1
            || count @"\b(LEFT|RIGHT|FULL)\b" > 0
            || (isAggregate(conn, source.Sql) && count @"\bGROUP\s+BY\b" = 0)
        let outputs =
            List.init (raw.sqlite3_column_count statement) (fun i ->
                let name = raw.sqlite3_column_name(statement, i).utf8_to_string()
                let table = raw.sqlite3_column_table_name(statement, i).utf8_to_string()
                let origin = raw.sqlite3_column_origin_name(statement, i).utf8_to_string()
                let column =
                    tables |> List.filter(fun t -> t.Name = table) |> List.collect _.Columns
                    |> List.tryFind(fun c -> c.Value.Name = origin)
                match source.DeclaredOutputs |> List.tryFind(fun o -> o.Name = name), column with
                | Some output, Some column when output.SqlType <> column.Value.SqlType -> failwith $"Output {name} is declared {output.SqlType}, but is {column.Value.SqlType}"
                | Some output, _ -> output
                | None, Some column -> NamedType(name, column.Value.SqlType, column.Value.Nullable || mayAddNulls)
                | None, None -> failwith $"Output {name} is computed, so its type must be declared")
        for name, _ in outputs |> List.countBy _.Name |> List.filter(fun (_, n) -> n > 1) do failwith $"Two outputs are called {name}"
        for name in source.DeclaredOutputs |> List.map _.Name |> List.except(outputs |> List.map _.Name) do failwith $"Output {name} is not returned"
        Query(source.Name, source.Sql, source.Inputs, outputs)

    static member Read(schemaSql: string, queriesSql: string) =
        use conn = new SqliteConnection("Data Source=:memory:")
        conn.Open()
        use create = conn.CreateCommand(CommandText = schemaSql)
        create.ExecuteNonQuery() |> ignore
        let listed =
            rows(conn, "SELECT name, type, wr, strict FROM pragma_table_list WHERE schema = 'main' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name", fun r ->
                r.GetString 0, r.GetString 1, r.GetInt64 2 = 0L, r.GetInt64 3 = 1L)
        let hasViews = listed |> List.exists(fun (_, kind, _, _) -> kind = "view")
        let tables =
            listed |> List.filter(fun (_, kind, _, _) -> kind = "table") |> List.map(fun (name, _, hasRowId, isStrict) ->
                if not isStrict then failwith $"Table {name} must be STRICT, or its columns can hold any type"
                Schema.ReadTable(conn, name, hasRowId))
        let queries =
            QuerySource.ParseAll queriesSql |> List.map(fun source ->
                try Schema.ReadQuery(conn, tables, hasViews, source)
                with e -> raise(Exception($"Query {source.Name}: {e.Message}", e)))
        Schema(tables, queries)
