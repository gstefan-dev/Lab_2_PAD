using Microsoft.Data.Sqlite;

// Fiecare nod DW are PROPRIA bază de date SQLite (fișier separat / volum separat în Docker).
public class ItemStore
{
    private const string Columns = "Id, Name, Value, Version, NodeId, Deleted, Seq";

    private readonly string _connectionString;
    private readonly SemaphoreSlim _writeLock = new(1, 1); // "compare-and-set" atomic pentru LWW

    public ItemStore(string dbPath)
    {
        _connectionString = new SqliteConnectionStringBuilder { DataSource = dbPath }.ToString();

        using var c = Open();
        Execute(c, """
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS Items (
                Id      TEXT PRIMARY KEY,
                Name    TEXT    NOT NULL,
                Value   TEXT    NOT NULL,
                Version INTEGER NOT NULL,
                NodeId  TEXT    NOT NULL,
                Deleted INTEGER NOT NULL,
                Seq     INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS IX_Items_Seq ON Items(Seq);
            """);
    }

    public Item? Get(string id)
    {
        using var c = Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = $"SELECT {Columns} FROM Items WHERE Id = $id";
        cmd.Parameters.AddWithValue("$id", id);
        using var r = cmd.ExecuteReader();
        return r.Read() ? ReadItem(r) : null;
    }

    public List<Item> GetAll(bool includeDeleted = false)
    {
        using var c = Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = $"SELECT {Columns} FROM Items {(includeDeleted ? "" : "WHERE Deleted = 0")} ORDER BY Name";
        using var r = cmd.ExecuteReader();
        var list = new List<Item>();
        while (r.Read()) list.Add(ReadItem(r));
        return list;
    }

    // Modificările aplicate pe acest nod după poziția "after" (pentru anti-entropy).
    public ChangesPage GetChangesAfter(long after, int limit = 500)
    {
        using var c = Open();
        using var cmd = c.CreateCommand();
        cmd.CommandText = $"SELECT {Columns} FROM Items WHERE Seq > $after ORDER BY Seq LIMIT $limit";
        cmd.Parameters.AddWithValue("$after", after);
        cmd.Parameters.AddWithValue("$limit", limit);

        var changes = new List<Change>();
        using (var r = cmd.ExecuteReader())
            while (r.Read()) changes.Add(new Change(ReadItem(r), r.GetInt64(6)));

        cmd.CommandText = "SELECT COALESCE(MAX(Seq), 0) FROM Items";
        cmd.Parameters.Clear();
        var maxSeq = (long)cmd.ExecuteScalar()!;
        return new ChangesPage(changes, maxSeq);
    }

    // Aplică o modificare (locală sau venită de la alt nod) DOAR dacă câștigă conflictul LWW.
    // E idempotentă: aceeași modificare primită de 2 ori nu schimbă nimic.
    public async Task<bool> ApplyAsync(Item incoming)
    {
        await _writeLock.WaitAsync();
        try
        {
            var current = Get(incoming.Id);
            if (current is not null && !Lww.Wins(incoming, current))
                return false; // avem deja o versiune mai nouă

            using var c = Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = """
                INSERT INTO Items (Id, Name, Value, Version, NodeId, Deleted, Seq)
                VALUES ($id, $name, $value, $version, $node, $deleted,
                        (SELECT COALESCE(MAX(Seq), 0) + 1 FROM Items))
                ON CONFLICT(Id) DO UPDATE SET
                    Name = excluded.Name, Value = excluded.Value, Version = excluded.Version,
                    NodeId = excluded.NodeId, Deleted = excluded.Deleted, Seq = excluded.Seq;
                """;
            cmd.Parameters.AddWithValue("$id", incoming.Id);
            cmd.Parameters.AddWithValue("$name", incoming.Name);
            cmd.Parameters.AddWithValue("$value", incoming.Value);
            cmd.Parameters.AddWithValue("$version", incoming.Version);
            cmd.Parameters.AddWithValue("$node", incoming.NodeId);
            cmd.Parameters.AddWithValue("$deleted", incoming.Deleted ? 1 : 0);
            cmd.ExecuteNonQuery();
            return true;
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private SqliteConnection Open()
    {
        var c = new SqliteConnection(_connectionString);
        c.Open();
        return c;
    }

    private static void Execute(SqliteConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static Item ReadItem(SqliteDataReader r) =>
        new(r.GetString(0), r.GetString(1), r.GetString(2), r.GetInt64(3), r.GetString(4), r.GetInt64(5) == 1);
}
