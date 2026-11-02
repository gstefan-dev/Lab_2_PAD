# Laborator 2 – Cache și reziliență (.NET 8)

## Arhitectura

```
                 ┌─────────────────────────────────────────┐
  Client ──HTTP──▶  Proxy (ASP.NET Core)        :8080       │
                 │   • evidența clienților (429 la abuz)    │
                 │   • cache Redis (TTL + invalidare)  ◀────┼──▶ Redis
                 │   • load balancing (RR / least-conn)     │
                 │   • health-check + failover              │
                 └──────┬──────────────┬──────────────┬─────┘
                        ▼              ▼              ▼
                   dw1 :5001      dw2 :5002      dw3 :5003
                   SQLite propriu SQLite propriu SQLite propriu
                        ◀──── replicare push + anti-entropy ────▶
```

| Proiect  | Fișiere cheie |
|----------|---------------|
| `DwNode` | `Program.cs` (API), `ItemStore.cs` (SQLite + LWW), `Replicator.cs` (push + anti-entropy), `HybridClock.cs` |
| `Proxy`  | `ProxyHandler.cs` (cache + LB + failover), `LoadBalancer.cs`, `HealthChecker.cs`, `ResponseCache.cs`, `ClientTracker.cs` |

## Pornire

```bash
docker compose up --build
```

Apoi: cererile din `demo.http` și demonstrația de conflict `pwsh ./demo-conflict.ps1`.

Demo cădere nod: `docker compose stop dw2` → cererile prin proxy merg în continuare (failover);
`docker compose start dw2` → nodul își recuperează singur datele lipsă prin anti-entropy.

## Cum e acoperit baremul

| Nota | Cerință | Implementare |
|------|---------|--------------|
| 5 | DW prin HTTP, GET/PUT/POST, concurent, DB | `DwNode`: Minimal API (Kestrel procesează cererile în paralel), SQLite în mod WAL, scrierile serializate cu `SemaphoreSlim` |
| 6 | Clienții vorbesc cu proxy-ul | `Proxy` pe :8080, tot ce e sub `/api` e trimis spre DW |
| 7 | Load balancing | `LoadBalancer.cs`: round-robin (implicit), least-connections, random. Header `X-Node` arată ce nod a răspuns |
| 8 | Cache cu expirare și invalidare | `ResponseCache.cs`: Redis, TTL 30s; POST/PUT/DELETE invalidează lista și actualizează/șterg item-ul. Header `X-Cache: HIT/MISS` |
| 9 | Excepții + smart proxy | Nod căzut → scos din rotație + cererea reîncercată pe alt nod; health-check la 3s; 503 dacă toate sunt căzute; 400/404 la cereri invalide; Redis căzut → se merge direct la DW. `ClientTracker`: conexiuni active/total/respinse per client, limită de cereri simultane, `GET /proxy/stats` |
| 10 | DB per nod, replicare, conflicte | Fiecare nod are propriul fișier SQLite; replicare push + anti-entropy; conflicte rezolvate prin **Last-Write-Wins cu Hybrid Logical Clock** |

## Strategia de rezolvare a conflictelor (nota 10)

**Alegerea: Last-Write-Wins (LWW) pe bază de versiune HLC, cu tombstone-uri pentru ștergeri.**

1. **Fiecare modificare primește o versiune** = timestamp de la un ceas hibrid (`HybridClock`):
   `max(ora curentă, ultima versiune văzută + 1)`. Când un nod primește o versiune de la altul, își „avansează” ceasul peste ea.
   → Dacă o modificare e făcută *după* ce nodul a văzut alta, ea are garantat versiune mai mare (se respectă cauzalitatea), chiar dacă ceasurile nodurilor diferă puțin.
2. **Ștergerea nu elimină rândul**, ci îl marchează `Deleted = true` cu o versiune nouă (tombstone).
   Astfel „update pe un nod + delete pe altul” devin două versiuni ale aceluiași rând, comparate cu aceeași regulă. Fără tombstone, un update vechi ar putea „reînvia” un rând șters.
3. **Regula:** câștigă versiunea mai mare; la egalitate câștigă `NodeId` mai mare (`Lww.Wins`).
   Ordinea e totală și deterministă → toate nodurile aleg același câștigător.
4. **Convergență:** aplicarea e idempotentă și nu depinde de ordinea sosirii; replicarea push + anti-entropy (pull la 5s, bazat pe un `Seq` local) garantează că fiecare nod primește în final toate modificările, chiar și după cădere sau partiție. Deci toate nodurile ajung la aceleași date (*eventual consistency*). Formal, fiecare rând e un registru LWW – un CRDT simplu.

**De ce LWW și nu alternative:**
- *Vector clocks* detectează conflictul, dar nu îl rezolvă – ar trebui o regulă de merge sau intervenția utilizatorului. Pentru înregistrări simple cheie-valoare e prea complex.
- *Nod master unic* pentru scrieri elimină conflictele, dar dacă masterul cade nu se mai poate scrie (pierdem disponibilitatea).
- *Dezavantajul LWW:* una din cele două modificări concurente se pierde. E acceptabil aici – rezultatul reflectă „ultima intenție” și e identic pe toate nodurile. Același model îl folosește Cassandra.

Alternativă de politică ușor de schimbat: *delete-wins* (o ștergere câștigă mereu) – doar se modifică `Lww.Wins`.

## Demonstrația de conflict (`demo-conflict.ps1`)

1. Creează un item prin proxy → apare pe toate cele 3 noduri.
2. Izolează `dw1` și `dw2` (`POST /internal/partition/on`), face UPDATE pe dw1 și DELETE pe dw2 → **3 stări diferite** (dw3 are încă originalul).
3. Reface rețeaua → după anti-entropy toate nodurile au aceeași stare (aici delete-ul, fiind ulterior).

---

# Partea teoretică

## 1. Ce este un reverse proxy? Exemple

Un **reverse proxy** este un server care stă în fața serverelor de aplicație și primește cererile clienților în locul lor, apoi le trimite mai departe la unul din serverele din spate și întoarce răspunsul. Clientul vede o singură adresă și nu știe câte servere sunt în spate.

*Diferența față de forward proxy:* forward proxy reprezintă **clientul** (ex. proxy de firmă pentru acces la internet); reverse proxy reprezintă **serverul**.

**Ce poate face:** load balancing, cache, terminare SSL/TLS, compresie, ascunderea topologiei interne, rate limiting, autentificare, WAF, rutare după URL.

**Exemple:** Nginx, HAProxy, Traefik, Envoy, Apache HTTP Server (`mod_proxy`), Caddy, YARP (Microsoft, .NET), Varnish (orientat pe cache); în cloud: AWS ALB/ELB, Azure Application Gateway, Google Cloud Load Balancing, Cloudflare.

## 2. Ce este scaling-ul? Tipuri

**Scalabilitatea** = capacitatea sistemului de a face față unei încărcări crescute prin adăugarea de resurse.

- **Vertical (scale up):** un server mai puternic (CPU, RAM, disc). Simplu, fără modificări în cod, dar are o limită fizică, devine scump și rămâne un punct unic de cădere.
- **Orizontal (scale out):** mai multe servere identice în spatele unui load balancer. Practic nelimitat și tolerant la căderi, dar aplicația trebuie să fie *stateless* (starea în DB/Redis), și apar probleme de sistem distribuit (consistență, replicare).
- **Diagonal:** combinație – crești vertical până la un prag, apoi orizontal.
- **Auto-scaling:** numărul de instanțe crește/scade automat după încărcare (ex. Kubernetes HPA).

La baze de date, scalarea orizontală înseamnă **replicare** (copii ale datelor, pentru citiri și reziliență) și **sharding/partiționare** (fiecare nod deține o parte din date).

## 3. Algoritmi de load balancing

**Statici** (nu țin cont de starea serverelor):
- **Round-Robin** – pe rând: 1, 2, 3, 1, 2, 3…
- **Weighted Round-Robin** – serverele mai puternice primesc mai multe cereri, proporțional cu ponderea.
- **Random** – server ales aleator.
- **IP Hash** – `hash(IP client) % N`; același client ajunge mereu la același server (sticky sessions).
- **Consistent hashing** – ca IP hash, dar la adăugarea/scoaterea unui server se remapează doar o mică parte din chei (folosit în Cassandra, cache-uri distribuite).
- **URL hash** – după calea cererii, util pentru cache.

**Dinamici** (țin cont de starea serverelor):
- **Least Connections** – serverul cu cele mai puține conexiuni active.
- **Weighted Least Connections** – conexiuni active raportate la capacitate.
- **Least Response Time** – serverul care răspunde cel mai repede.
- **Resource-based** – după CPU/RAM raportate de servere.

Load balancerele pot lucra pe **nivelul 4** (TCP/UDP, după IP/port) sau **nivelul 7** (HTTP, după URL, headere, cookie-uri). În laborator: L7, round-robin / least-connections / random.

## 4. Caching – ce este, cum funcționează, implementare, cea mai mare problemă

**Cache** = un strat de stocare rapidă (de obicei în memorie) care păstrează copii ale datelor cerute des, ca să nu le mai calculăm/citim din sursa lentă (DB, alt serviciu).

**Cum funcționează:** la o cerere se verifică întâi cache-ul. Dacă datele sunt acolo → **cache hit** (răspuns rapid). Dacă nu → **cache miss**: se citește din sursă, se salvează în cache și se returnează.

**Unde poate exista:** browser (header-ele `Cache-Control`, `ETag`), CDN, reverse proxy (Nginx, Varnish), aplicație (în memorie – `IMemoryCache`), cache distribuit (Redis, Memcached), cache-ul intern al bazei de date.

**Strategii de scriere/citire:**
- **Cache-aside (lazy loading)** – aplicația citește din cache; la miss citește din DB și populează cache-ul. (folosit în laborator pentru GET)
- **Read-through** – cache-ul însuși încarcă datele din DB la miss.
- **Write-through** – la scriere se actualizează simultan DB și cache. (folosit în laborator pentru POST/PUT)
- **Write-behind (write-back)** – se scrie în cache, iar în DB asincron mai târziu (rapid, dar risc de pierdere).
- **Refresh-ahead** – datele sunt reîmprospătate înainte să expire.

**Eliminarea datelor:** **TTL** (expirare după un timp), politici când cache-ul e plin: **LRU** (cel mai puțin recent folosit), **LFU** (cel mai rar folosit), **FIFO**.

**Cea mai mare problemă: invalidarea cache-ului / consistența datelor.** Când datele din sursă se schimbă, copia din cache devine **învechită (stale)** și cineva poate primi date greșite. E greu de știut exact când și ce trebuie invalidat, mai ales în sisteme distribuite cu mai multe noduri și cereri concurente (ex. un GET citește valoarea veche, între timp vine un PUT care invalidează, apoi GET-ul scrie în cache valoarea veche). Soluții: TTL ca plasă de siguranță, invalidare explicită la scriere, write-through, versionarea cheilor. Phil Karlton spunea că invalidarea cache-ului e unul din cele mai grele lucruri din informatică.

Alte probleme: **cache stampede** (multe cereri simultane la expirarea unei chei populare lovesc toate DB-ul), **cold start** (cache gol după repornire), consumul de memorie.

## 5. Teorema CAP

Formulată de Eric Brewer (2000): un sistem distribuit **nu poate garanta simultan toate trei** proprietățile:

- **C – Consistency:** toate nodurile văd aceleași date în același moment; orice citire returnează ultima scriere.
- **A – Availability:** orice cerere către un nod funcțional primește un răspuns (fără eroare), chiar dacă nu e cel mai recent.
- **P – Partition tolerance:** sistemul continuă să funcționeze chiar dacă rețeaua dintre noduri se întrerupe (mesajele se pierd).

Într-un sistem distribuit real partițiile de rețea **se vor întâmpla**, deci P este obligatoriu. Alegerea reală este: **în timpul unei partiții, renunți la C sau la A?**

- **CP** – refuză cereri ca să nu returneze date inconsistente: ZooKeeper, etcd, HBase, MongoDB (setări implicite).
- **AP** – răspunde mereu, datele devin consistente ulterior (*eventual consistency*): Cassandra, DynamoDB, CouchDB, Riak.
- **CA** – posibil doar fără partiții, adică pe un singur nod (ex. o bază relațională clasică).

**Extensia PACELC:** dacă există Partiție → alegi între A și C; Else (funcționare normală) → alegi între Latență și Consistență.

**Sistemul din laborator este AP:** în timpul unei partiții fiecare nod acceptă în continuare citiri și scrieri (disponibilitate), datele pot diferi temporar între noduri, iar după refacerea rețelei conflictele sunt rezolvate prin LWW și toate nodurile converg (consistență eventuală).
