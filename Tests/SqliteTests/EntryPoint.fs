module SqliteTests.EntryPoint

open SimpleTests

[<EntryPoint>]
let main args =
    Runner.Run(args, [ TestFolder("SqliteTests", [ WriterTests.WriterTestList; GeneratedTests.GeneratedTestList ]) ])
