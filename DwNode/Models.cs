// Un rând din baza de date. Version = timestamp HLC al ultimei modificări.
// Deleted = "tombstone": la ștergere nu eliminăm rândul, doar îl marcăm,
// ca ștergerea să se poată replica și să câștige/piardă conflicte ca un update normal.
public record Item(string Id, string Name, string Value, long Version, string NodeId, bool Deleted);

public record ItemInput(string? Name, string? Value);

// Seq = numărul de ordine LOCAL al modificării pe nodul care o trimite (folosit de anti-entropy).
public record Change(Item Item, long Seq);

public record ChangesPage(List<Change> Changes, long MaxSeq);

public record NodeInfo(string Id, string[] Peers);

public static class Lww
{
    // Last-Write-Wins: versiunea mai mare câștigă; la egalitate decide NodeId.
    // Rezultă o ordine TOTALĂ, deci toate nodurile aleg același câștigător, indiferent
    // în ce ordine primesc modificările → toate ajung la aceleași date.
    public static bool Wins(Item incoming, Item current) =>
        incoming.Version != current.Version
            ? incoming.Version > current.Version
            : string.CompareOrdinal(incoming.NodeId, current.NodeId) > 0;
}
