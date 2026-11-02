# Laboratorul 2 – Cache și reziliență
### Explicații detaliate ale implementării (.NET 8, nota 10)

---

## Cuprins

1. [Ce face sistemul, pe scurt](#1-ce-face-sistemul-pe-scurt)
2. [Arhitectura și containerele](#2-arhitectura-și-containerele)
3. [Drumul unei cereri prin sistem](#3-drumul-unei-cereri-prin-sistem)
4. [Nodul Data Warehouse (DwNode)](#4-nodul-data-warehouse-dwnode)
5. [Proxy-ul (Proxy)](#5-proxy-ul-proxy)
6. [Load balancing – Round-Robin în detaliu](#6-load-balancing--round-robin-în-detaliu)
7. [Cache-ul în Redis](#7-cache-ul-în-redis)
8. [Tratarea excepțiilor și smart-proxy](#8-tratarea-excepțiilor-și-smart-proxy)
9. [Replicarea între noduri](#9-replicarea-între-noduri)
10. [Rezolvarea conflictelor](#10-rezolvarea-conflictelor)
11. [Docker Compose](#11-docker-compose)
12. [Cum se testează fiecare notă](#12-cum-se-testează-fiecare-notă)
13. [Întrebări probabile la susținere](#13-întrebări-probabile-la-susținere)
14. [Partea teoretică](#14-partea-teoretică)

---

## 1. Ce face sistemul, pe scurt

Laboratorul construiește un **sistem distribuit mic** care stochează date și rămâne funcțional chiar dacă o parte din el cade. Fiecare notă din barem adaugă un strat:

| Nota | Cerința | Ce adaugă |
|------|---------|-----------|
| 5 | Nod DW accesibil prin HTTP, GET/PUT/POST, concurent, cu bază de date | Un server care salvează date |
| 6 | Clienții comunică prin proxy | Un intermediar în fața serverului |
| 7 | Load balancing între mai multe noduri DW | Mai multe servere, munca împărțită între ele |
| 8 | Caching în proxy (Redis), cu expirare și invalidare | Datele cerute des nu se mai citesc din bază de fiecare dată |
| 9 | Tratarea excepțiilor + smart-proxy cu evidența clienților | Sistemul supraviețuiește când ceva se strică |
| 10 | Fiecare nod are propria bază, datele se replică, conflictele se rezolvă | Nu mai există o bază comună; nodurile se sincronizează singure |

---

## 2. Arhitectura și containerele

```
                 ┌──────────────────────────────────────────┐
  Client ──HTTP──▶  Proxy (ASP.NET Core)          :8080      │
                 │   • evidența clienților (429 la abuz)     │
                 │   • cache Redis (TTL + invalidare)  ◀─────┼──▶ Redis
                 │   • load balancing (round-robin)          │
                 │   • health-check + failover               │
                 └──────┬───────────────┬───────────────┬────┘
                        ▼               ▼               ▼
                   dw1 :5001       dw2 :5002       dw3 :5003
                   SQLite propriu  SQLite propriu  SQLite propriu
                        ◀──── replicare push + anti-entropy ────▶
```

Proiectul are **două aplicații .NET**, din care Docker pornește **5 containere**:

| Aplicație | Containere | Rol |
|-----------|------------|-----|
| **DwNode** | `dw1`, `dw2`, `dw3` (aceeași imagine) | Stochează datele. Fiecare are baza lui SQLite și se sincronizează cu ceilalți. |
| **Proxy** | `proxy` | Punctul de intrare pentru clienți. Nu stochează date: distribuie cererile, face cache, failover și evidența clienților. |
| *(imagine gata făcută)* | `redis` | Cache-ul folosit de proxy. |

Cele 3 noduri DW rulează **același cod**. Diferă doar prin variabilele de mediu:

```yaml
NODE_ID: dw1                              # numele nodului
PEERS: http://dw2:8080,http://dw3:8080    # cu cine se sincronizează
DB_PATH: /data/dw1.db                     # baza lui proprie
```

**Proxy-ul e „principal” doar în sensul că e ușa de intrare.** Clientul vorbește numai cu `localhost:8080` și nu știe câte noduri există în spate. Logica de date (CRUD, replicare, conflicte) e în DwNode.

Porturile `5001–5003` ale nodurilor sunt expuse doar pentru demonstrație și debugging. Într-un sistem real ar fi accesibile numai din rețeaua internă Docker.

### Structura fișierelor

```
Lab2/
├── DwNode/
│   ├── Program.cs        → endpoint-urile HTTP (public + intern)
│   ├── ItemStore.cs      → lucrul cu SQLite + regula LWW
│   ├── Replicator.cs     → replicarea (push + anti-entropy)
│   ├── HybridClock.cs    → ceasul care generează versiunile
│   ├── Models.cs         → Item, Change, regula Lww.Wins
│   └── Dockerfile
├── Proxy/
│   ├── Program.cs        → configurare, middleware clienți, /proxy/stats
│   ├── ProxyHandler.cs   → cache → load balancing → failover
│   ├── LoadBalancer.cs   → round-robin / least-connections / random
│   ├── HealthChecker.cs  → verifică nodurile la fiecare 3s
│   ├── ResponseCache.cs  → Redis cu TTL și invalidare
│   ├── ClientTracker.cs  → evidența conexiunilor clienților
│   └── Dockerfile
├── docker-compose.yml
├── demo.http             → cereri de test pentru Rider
└── demo-conflict.ps1     → demonstrația de conflict (nota 10)
```

---

## 3. Drumul unei cereri prin sistem

### Citire: `GET /api/items/abc`

1. Clientul trimite cererea la proxy (`localhost:8080`).
2. Proxy-ul caută întâi în **Redis** cheia `item:abc`.
   - **Găsit (cache HIT)** → răspunde imediat cu header `X-Cache: HIT`. Niciun nod DW nu e deranjat.
   - **Negăsit (cache MISS)** → continuă.
3. Proxy-ul alege un nod DW prin **round-robin**.
4. Nodul citește din baza lui SQLite și răspunde.
5. Proxy-ul salvează răspunsul în Redis pentru 30s și îl trimite clientului cu `X-Cache: MISS`.

### Scriere: `PUT /api/items/abc`

1. Proxy-ul trimite cererea la un nod ales prin round-robin, de exemplu dw2.
2. dw2 validează datele, generează o versiune nouă și salvează în baza **lui**.
3. dw2 pune modificarea în coada de replicare și răspunde imediat (`200`).
4. În fundal, dw2 trimite modificarea **direct** la dw1 și dw3 (nu prin proxy).
5. Proxy-ul actualizează cache-ul: șterge lista (`items:all`) și pune noua versiune a item-ului în cache.

### Inserare: se inserează în toate bazele?

**Da, dar nu în același moment:**

1. **Imediat, pe un singur nod**: cel ales de proxy. Acesta salvează și răspunde `201`.
2. **După câteva milisecunde, pe celelalte**: nodul trimite item-ul vecinilor (push).
3. Dacă un nod era căzut, nu pierde nimic: când repornește, aduce item-ul prin anti-entropy în maximum ~5s.

Aceasta e diferența față de nota 7: acolo toate nodurile scriu într-o **singură bază comună**; la nota 10 fiecare are **baza lui**, iar datele se copiază între ele.

---

## 4. Nodul Data Warehouse (DwNode)

Un nod DW este o aplicație ASP.NET Core cu 4 componente, toate create **o singură dată** la pornire (singleton) și partajate de toate cererile:

| Componentă | Fișier | Rol |
|------------|--------|-----|
| Endpoint-urile | `Program.cs` | Primesc cererile HTTP și le validează |
| `ItemStore` | `ItemStore.cs` | Citește și scrie în SQLite |
| `HybridClock` | `HybridClock.cs` | Generează versiunea fiecărei modificări |
| `Replicator` | `Replicator.cs` | Rulează în fundal: trimite și aduce modificări |

### 4.1 La pornire

1. Citește `NODE_ID`, `PEERS`, `DB_PATH` din variabilele de mediu.
2. `ItemStore` deschide fișierul SQLite și creează tabela `Items` dacă nu există.
3. Pornește `Replicator` în fundal (`BackgroundService`) cu două bucle: push și anti-entropy.
4. Kestrel (serverul web din .NET) ascultă pe portul 8080.

### 4.2 Tabela `Items`

| Coloană | Tip | Rol |
|---------|-----|-----|
| `Id` | TEXT (cheie primară) | identificatorul unic (GUID) |
| `Name` | TEXT | numele |
| `Value` | TEXT | valoarea |
| `Version` | INTEGER | timestamp-ul ultimei modificări → **decide conflictele** |
| `NodeId` | TEXT | nodul care a făcut ultima modificare → **departajare la egalitate** |
| `Deleted` | INTEGER | `1` = șters (tombstone) |
| `Seq` | INTEGER | număr de ordine **local** → folosit de anti-entropy |

### 4.3 Endpoint-urile publice (`/api/items`)

| Metodă | Rută | Rezultat |
|--------|------|----------|
| GET | `/api/items` | lista item-urilor neșterse |
| GET | `/api/items/{id}` | un item, sau `404` |
| POST | `/api/items` | creează item → `201 Created` |
| PUT | `/api/items/{id}` | modifică → `200`, sau `404` dacă nu există |
| DELETE | `/api/items/{id}` | marchează ca șters → `204`, sau `404` |

Fiecare răspuns are header-ul `X-Node` care arată ce nod l-a procesat.

### 4.4 Ce se întâmplă la `PUT /api/items/abc`

```
1. Kestrel primește cererea pe un fir din thread pool
2. ASP.NET transformă JSON-ul în ItemInput      → JSON stricat? 400 automat
3. Validate(input)                              → name gol / prea lung? 400
4. store.Get("abc")                             → nu există / e șters? 404
5. clock.Next()                                 → versiune nouă, ex. 1730550000123
6. store.ApplyAsync(item)                       → salvează în SQLite
7. repl.Publish(item)                           → pune în coada de replicare
8. Răspuns 200 + header X-Node: dw2
```

Pasul 7 **nu așteaptă** ca vecinii să primească modificarea. Doar o pune în coadă, iar replicarea se face în fundal. De aceea clientul primește răspunsul rapid.

`DELETE` urmează aceiași pași, doar că la pasul 6 se salvează rândul cu `Deleted = true`. `GET` face doar pașii 1, 4 și 8.

### 4.5 Concurența (cerința de la nota 5)

- **Citirile rulează în paralel.** Fiecare cerere deschide propria conexiune SQLite, iar modul **WAL** (Write-Ahead Logging) permite mai multe citiri simultane chiar în timpul unei scrieri.
- **Scrierile trec una câte una** prin `_writeLock` (un `SemaphoreSlim(1, 1)`). Motivul: o scriere înseamnă „citesc versiunea curentă → compar → scriu”. Dacă două scrieri ar face asta simultan, ambele ar putea crede că au câștigat. Lock-ul face acest pas **atomic**.

```csharp
await _writeLock.WaitAsync();
try
{
    var current = Get(incoming.Id);
    if (current is not null && !Lww.Wins(incoming, current))
        return false;           // am deja ceva mai nou
    // INSERT ... ON CONFLICT DO UPDATE ...
    return true;
}
finally { _writeLock.Release(); }
```

### 4.6 Endpoint-urile interne (`/internal/...`)

Folosite doar de celelalte noduri, de proxy și de demo:

| Endpoint | Cine îl folosește | Rol |
|----------|-------------------|-----|
| `POST /internal/replicate` | alt nod (push) | îți trimite o modificare |
| `GET /internal/changes?after=N` | alt nod (anti-entropy) | îți cere modificările cu `Seq > N` |
| `GET /internal/items` | tu, la verificare | starea brută, inclusiv tombstone-urile |
| `GET /internal/items/{id}` | scriptul de demo | un rând brut |
| `POST /internal/partition/on` / `off` | scriptul de demo | simulează întreruperea rețelei |
| `GET /health` | proxy-ul, la fiecare 3s | confirmă că nodul trăiește |

### 4.7 Pe scurt

Un nod DW **nu știe nimic despre proxy, cache sau load balancing**. Știe trei lucruri: să-și păstreze datele, să le dea la cerere și să se sincronizeze cu vecinii.

---

## 5. Proxy-ul (Proxy)

Proxy-ul este propriul reverse proxy, scris în C#. Tot ce vine pe `/api/...` trece prin `ProxyHandler.HandleAsync`, în trei etape:

```
1. CACHE        → doar pentru GET: dacă e în Redis, răspunde direct
2. BUFFER BODY  → citește body-ul o singură dată, ca să-l poată retrimite altui nod
3. BALANSARE    → alege un nod; dacă nu răspunde, îl marchează căzut și încearcă altul
```

Componentele:

| Componentă | Rol |
|------------|-----|
| `LoadBalancer` | alege nodul (round-robin, least-connections, random) |
| `HealthChecker` | la fiecare 3s face `GET /health` pe fiecare nod |
| `ResponseCache` | cache-ul Redis |
| `ClientTracker` | evidența conexiunilor fiecărui client |
| `ProxyHandler` | leagă totul: cache → balansare → failover |

Header-ele adăugate de proxy în răspuns:

| Header | Semnificație |
|--------|--------------|
| `X-Cache: HIT / MISS` | răspunsul a venit din cache sau de la un nod |
| `X-Node: dw2` | ce nod a procesat cererea |
| `X-Backend: http://dw2:8080` | adresa internă a nodului |

---

## 6. Load balancing – Round-Robin în detaliu

**Round-robin înseamnă „pe rând, în cerc”**: fiecare cerere nouă merge la următorul nod, iar după ultimul o ia de la capăt.

```
Cererea 1 → dw1
Cererea 2 → dw2
Cererea 3 → dw3
Cererea 4 → dw1   ← reîncepe
Cererea 5 → dw2
```

### 6.1 Codul

```csharp
private int _next = -1;

return candidates[(int)((uint)Interlocked.Increment(ref _next) % (uint)candidates.Count)];
```

- `_next` e un **contor** care crește cu 1 la fiecare cerere.
- `% candidates.Count` transformă contorul în **index** valid în listă.
- `Interlocked.Increment` face incrementarea **atomic**, sigur în condiții de concurență.
- Conversia la `uint` evită un index negativ dacă, după miliarde de cereri, contorul depășește `int.MaxValue` și devine negativ.

### 6.2 De ce pornește contorul de la `-1`?

`Interlocked.Increment` face două lucruri, în ordinea asta:
1. **crește** valoarea cu 1;
2. **returnează noua valoare**.

| Cererea | `_next` înainte | `Increment` returnează | Index | Nod |
|---------|-----------------|------------------------|-------|-----|
| 1 | -1 | **0** | 0 % 3 = 0 | dw1 |
| 2 | 0 | **1** | 1 % 3 = 1 | dw2 |
| 3 | 1 | **2** | 2 % 3 = 2 | dw3 |

E la fel ca `++_next` (pre-increment), dar sigur pentru mai multe fire. Dacă ar porni de la `0`, prima cerere ar merge la dw2. Cu `-1`, ordinea e cea naturală: dw1, dw2, dw3.

### 6.3 Cum funcționează `%` (modulo)

`%` dă **restul împărțirii**. De exemplu `7 % 3`: 7 = 3 × 2 + **1**, deci restul este **1**.

Cu 3 noduri, restul poate fi doar **0, 1 sau 2**, adică exact indicii din listă:

```
candidates[0] = dw1
candidates[1] = dw2
candidates[2] = dw3
```

| Cererea | Contor | Calcul | Rest = index | Nod |
|---------|--------|--------|--------------|-----|
| 1 | 0 | 0 = 3×0 + **0** | 0 | dw1 |
| 2 | 1 | 1 = 3×0 + **1** | 1 | dw2 |
| 3 | 2 | 2 = 3×0 + **2** | 2 | dw3 |
| 4 | 3 | 3 = 3×1 + **0** | 0 | dw1 |
| 5 | 4 | 4 = 3×1 + **1** | 1 | dw2 |
| 6 | 5 | 5 = 3×1 + **2** | 2 | dw3 |
| 7 | 6 | 6 = 3×2 + **0** | 0 | dw1 |
| … | 1000 | 1000 = 3×333 + **1** | 1 | dw2 |

În formula `contor = noduri × cercuri + rest`:

| Număr | Semnificație |
|-------|--------------|
| contorul | a câta cerere este |
| noduri | câte noduri sănătoase sunt |
| cercuri (câtul) | câte cercuri complete s-au făcut deja – **nu e folosit în cod** |
| rest | poziția în cercul curent = **indexul nodului ales** |

Contorul poate crește oricât, dar restul rămâne mereu între 0 și `noduri - 1`, deci indexul nu iese niciodată din listă.

### 6.4 Când un nod e căzut

`candidates` conține **doar nodurile sănătoase**. Dacă dw2 cade, lista devine `[dw1, dw3]` și se face `% 2`:

| Contor | Calcul | Rest | Nod |
|--------|--------|------|-----|
| 6 | 6 = 2×3 + **0** | 0 | dw1 |
| 7 | 7 = 2×3 + **1** | 1 | dw3 |
| 8 | 8 = 2×4 + **0** | 0 | dw1 |

Când health-check-ul vede că dw2 a revenit, el intră înapoi în listă automat. Același cod funcționează pentru orice număr de noduri.

### 6.5 Alți algoritmi disponibili

Se aleg cu `LB_ALGORITHM` în `docker-compose.yml`:

| Valoare | Algoritm | Cum alege |
|---------|----------|-----------|
| `round-robin` (implicit) | Round-Robin | pe rând, în cerc |
| `least-connections` | Least Connections | nodul cu cele mai puține cereri în curs |
| `random` | Random | aleator |

**Round-robin:** simplu, rapid, împarte egal. **Dezavantaj:** nu ține cont de cât de ocupat e fiecare nod. Dacă unele cereri sunt grele, un nod poate ajunge supraîncărcat. Pentru asta există **least-connections**: fiecare `Backend` ține contorul `Active` (cereri în curs), crescut la `Begin()` și scăzut la `End()`.

---

## 7. Cache-ul în Redis

### 7.1 Ce se cache-uiește

| Cerere | Cheie Redis |
|--------|-------------|
| `GET /api/items` | `items:all` |
| `GET /api/items/{id}` | `item:{id}` |
| orice altceva | nu se cache-uiește |

### 7.2 Expirarea (TTL)

Fiecare valoare se salvează cu **TTL = 30 secunde** (`CACHE_TTL_SECONDS`). După 30s Redis o șterge singur, iar următorul GET merge la un nod (`MISS`). TTL-ul e **plasa de siguranță**: chiar dacă o invalidare ratează, datele vechi nu rămân mai mult de 30s.

### 7.3 Invalidarea la modificări

După o scriere reușită (`2xx`), proxy-ul actualizează cache-ul:

| Operație | Ce se întâmplă în cache |
|----------|-------------------------|
| POST | șterge `items:all`, **pune** noul item în `item:{id}` |
| PUT | șterge `items:all`, **pune** noua versiune în `item:{id}` |
| DELETE | șterge `items:all` și `item:{id}` |

### 7.4 De ce write-through la POST/PUT și nu doar ștergere?

Replicarea durează câteva milisecunde. Fără write-through, poate apărea situația:

1. PUT ajunge pe dw1 → cache-ul e golit.
2. Imediat după, un GET ajunge pe dw2, care **încă n-a primit** replicarea.
3. dw2 returnează valoarea veche, iar proxy-ul o **salvează în cache** pentru 30s.

Punând direct răspunsul PUT-ului în cache, următorul GET primește valoarea nouă din cache, indiferent de nodul la care ar fi ajuns.

### 7.5 Dacă Redis cade

Conexiunea e creată cu `AbortOnConnectFail = false`, deci proxy-ul pornește și fără Redis și se reconectează singur. Toate operațiile din `ResponseCache` sunt în `try/catch`: dacă Redis nu răspunde, cache-ul e ignorat și cererea merge direct la noduri. **Cache-ul e doar o optimizare, nu o dependență critică.**

---

## 8. Tratarea excepțiilor și smart-proxy

### 8.1 Cereri invalide

| Situație | Răspuns |
|----------|---------|
| `name` lipsă sau gol | `400` – „Câmpul 'name' este obligatoriu” |
| `name` > 100 caractere | `400` |
| `value` > 1000 caractere | `400` |
| JSON stricat sau body lipsă | `400` (automat din ASP.NET Core) |
| Item inexistent sau șters | `404` |
| Toate nodurile căzute | `503` – „Niciun nod Data Warehouse nu este disponibil” |
| Prea multe cereri simultane de la un client | `429` |

### 8.2 Căderea unui nod: două mecanisme

**Health-check (`HealthChecker.cs`), proactiv.** La fiecare 3s face `GET /health` pe fiecare nod, cu timeout de 1s. Dacă nu răspunde, `Healthy = false` și nodul iese din rotație. Când revine, intră înapoi. În log apare: `Nodul http://dw2:8080 este acum DOWN / UP`.

**Failover la cerere (`ProxyHandler.cs`), reactiv.** Între două verificări, un nod poate cădea. Dacă cererea trimisă aruncă `HttpRequestException` (conexiune refuzată) sau timeout:
1. nodul e marcat imediat ca nesănătos;
2. cererea e **retrimisă la alt nod** (de aceea body-ul a fost citit în memorie la început);
3. abia dacă **toate** nodurile au eșuat, clientul primește `503`.

```csharp
var tried = new HashSet<Backend>();
while (lb.Pick(tried) is { } backend)
{
    tried.Add(backend);
    try { /* trimite, răspunde, return */ }
    catch (HttpRequestException) { backend.Healthy = false; /* încearcă următorul */ }
}
// 503
```

**„Ultima șansă”:** dacă toate nodurile par căzute, `LoadBalancer` le încearcă oricum pe cele neîncercate, ca să nu refuze cereri doar pentru că health-check-ul n-a apucat încă să vadă că un nod și-a revenit.

### 8.3 Evidența conexiunilor clienților (`ClientTracker.cs`)

Un middleware înregistrează fiecare cerere după adresa IP a clientului:

| Câmp | Semnificație |
|------|--------------|
| `Active` | câte cereri are clientul în curs acum |
| `Total` | câte cereri a făcut în total |
| `Rejected` | câte au fost respinse (limită depășită) |
| `LastSeen` | ultima activitate |

Dacă un client are mai mult de `MAX_CONNECTIONS_PER_CLIENT` (20) cereri **simultane**, cererea primește `429 Too Many Requests`. Toate contoarele folosesc `Interlocked`, sigure pentru concurență.

### 8.4 `GET /proxy/stats`

Arată starea completă a smart-proxy-ului:

```json
{
  "algorithm": "round-robin",
  "redisConnected": true,
  "cacheTtlSeconds": 30,
  "backends": [
    { "url": "http://dw1:8080", "healthy": true,  "active": 0, "total": 14 },
    { "url": "http://dw2:8080", "healthy": false, "active": 0, "total": 9 },
    { "url": "http://dw3:8080", "healthy": true,  "active": 1, "total": 13 }
  ],
  "clients": [
    { "client": "172.18.0.1", "active": 1, "total": 36, "rejected": 0, "lastSeen": "..." }
  ]
}
```

---

## 9. Replicarea între noduri

### 9.1 Pe unde circulă datele

Replicarea se face **direct de la nod la nod, fără proxy**. Fiecare nod știe adresele vecinilor din `PEERS`:

```yaml
dw2:
  environment:
    PEERS: http://dw1:8080,http://dw3:8080
```

```
Client ──▶ Proxy ──▶ dw2          (cererea clientului)
                     dw2 ──▶ dw1  (replicare directă)
                     dw2 ──▶ dw3  (replicare directă)
```

**De ce merge `http://dw1:8080`:** Docker Compose pune toate containerele într-o rețea internă cu DNS propriu. Numele serviciului devine adresa containerului. Portul este `8080`, cel din interiorul containerului, nu `5001`.

**De ce nu prin proxy:** proxy-ul alege el nodul (load balancing). Cererea de replicare ar putea ajunge înapoi la dw2 sau doar la un vecin. Pentru replicare trebuie ajuns **la fiecare nod anume**.

### 9.2 Două căi de replicare

**1. Push, imediat (`PushLoop`).**
După fiecare scriere, nodul pune modificarea într-un `Channel<Item>` (coadă). Un fir de fundal o scoate și o trimite tuturor vecinilor, în paralel, prin `POST /internal/replicate`.
- ✅ rapid (milisecunde)
- ❌ dacă un vecin e căzut în acel moment, mesajul se pierde

**2. Pull / anti-entropy, la fiecare 5s (`AntiEntropyLoop`).**
Fiecare nod îi întreabă periodic pe vecini: *„ce modificări ai avut de la ultima mea vizită?”*
- ✅ recuperează tot ce a ratat push-ul: nod căzut, rețea întreruptă, mesaj pierdut
- ❌ mai lent (până la 5s)

**Push asigură viteza, pull asigură garanția.** Fără pull, un nod căzut 5 minute n-ar afla niciodată ce a pierdut.

### 9.3 Cum funcționează anti-entropy: `Seq`

Fiecare rând are un `Seq`, un număr de ordine **local** care crește la fiecare modificare **aplicată pe acel nod**. Fiecare nod ține minte, pentru fiecare vecin, până la ce `Seq` a citit (`_cursors`):

```
dw3 → dw1:  GET /internal/changes?after=41
dw1:        { changes: [ ...tot ce are Seq > 41... ], maxSeq: 45 }
dw3:        aplic fiecare modificare (cu regula LWW), rețin cursor[dw1] = 45
```

**De ce `Seq` și nu `Version`?** `Version` e momentul **creării** modificării. Un nod poate primi azi, prin replicare, o modificare cu versiune veche, iar un cursor bazat pe versiune ar sări peste ea. `Seq` e momentul **sosirii pe nod**, deci orice modificare nou-sosită are mereu `Seq` mai mare decât tot ce era înainte.

**Replicare tranzitivă:** dacă dw3 nu poate vorbi cu dw1, dar poate cu dw2, primește modificările lui dw1 prin dw2, pentru că acolo au primit un `Seq` local nou.

**Fără bucle infinite:** un nod aplică o modificare (și îi dă `Seq` nou) **doar dacă câștigă**. Când vecinul i-o trimite înapoi, nu câștigă, deci nu se aplică și nu circulă la nesfârșit.

**Baza pierdută:** dacă un vecin își pierde baza (volum șters), `maxSeq` raportat de el devine mai mic decât cursorul ținut minte. Nodul își resetează cursorul la 0 și face resincronizare completă.

---

## 10. Rezolvarea conflictelor

### 10.1 Ce este un conflict

Rețeaua dintre dw1 și dw2 se întrerupe. În acel timp:
- un utilizator **modifică** item-ul `abc` pe **dw1**;
- alt utilizator **șterge** același item pe **dw2**.

Fiecare nod crede că are dreptate. Când rețeaua revine, trebuie decis ce rămâne, **la fel pe toate nodurile**.

### 10.2 Strategia aleasă: Last-Write-Wins (LWW)

Fiecare modificare are o `Version` (timestamp în ms) și un `NodeId`. Regula, din `Models.cs`:

```csharp
public static bool Wins(Item incoming, Item current) =>
    incoming.Version != current.Version
        ? incoming.Version > current.Version                         // 1. versiunea mai mare câștigă
        : string.CompareOrdinal(incoming.NodeId, current.NodeId) > 0; // 2. la egalitate, NodeId mai mare
```

Pasul 2 e doar o **departajare**, ca să nu existe niciodată remiză. Contează doar ca regula să fie aceeași pe toate nodurile.

### 10.3 Tombstone: de ce ștergerea nu elimină rândul

Dacă dw2 ar șterge rândul fizic:
1. Mai târziu, anti-entropy aduce de la dw1 un update **mai vechi** decât ștergerea.
2. dw2 nu mai are nimic cu care să compare, așa că creează rândul din nou: item-ul **„învie”**.

De aceea ștergerea doar **marchează** rândul: `Deleted = true`, cu versiune nouă. Ștergerea devine o modificare ca oricare alta și se compară după aceeași regulă LWW.

```csharp
var tombstone = current with { Version = clock.Next(), NodeId = node.Id, Deleted = true };
```

### 10.4 Ceasul hibrid (`HybridClock`)

**Problema:** ceasurile nodurilor pot diferi cu milisecunde sau secunde. Dacă dw1 e în urmă cu 2s, o modificare făcută pe dw1 *după* una de pe dw2 ar putea avea timestamp mai mic și ar pierde nedrept.

**Soluția:** un ceas logic hibrid (HLC, varianta simplă):

```csharp
public long Next()                       // la fiecare modificare locală
    => _last = Math.Max(UtcNow_ms, _last + 1);

public void Observe(long remoteVersion)  // la fiecare modificare primită de la alt nod
    => _last = Math.Max(_last, remoteVersion);
```

**Garanții:**
- versiunile generate de un nod **cresc mereu**, chiar dacă ceasul sistemului sare înapoi;
- dacă un nod **a văzut** o modificare și apoi face alta, a lui are **sigur** versiune mai mare. Se respectă **cauzalitatea**.

### 10.5 Scenariul din `demo-conflict.ps1`, pas cu pas

| Moment | dw1 | dw2 | dw3 |
|--------|-----|-----|-----|
| Creare prin proxy + replicare | `original`, v=1000 | `original`, v=1000 | `original`, v=1000 |
| Rețea întreruptă; UPDATE pe dw1 | `update dw1`, **v=2000** | `original`, v=1000 | `original`, v=1000 |
| DELETE pe dw2 | `update dw1`, v=2000 | **șters, v=2100** | `original`, v=1000 |
| ⚠️ Acum există **3 stări diferite** | | | |
| Rețeaua revine, anti-entropy | primește *șters v=2100* > 2000 → **aplică** | primește *update v=2000* < 2100 → **ignoră** | primește ambele → păstrează v=2100 |
| **Final** | șters, v=2100 | șters, v=2100 | șters, v=2100 |

Toate nodurile ajung la aceeași stare, **indiferent în ce ordine primesc mesajele**.

Dacă ordinea operațiilor ar fi inversă (întâi DELETE, apoi UPDATE), ar câștiga update-ul și item-ul ar exista din nou pe toate nodurile, tot identic peste tot.

### 10.6 De ce converg garantat (argumentul formal)

1. **Ordine totală, deterministă.** Perechea (Version, NodeId) compară oricare două modificări la fel pe orice nod, deci toți aleg același câștigător.
2. **Comutativitate.** A apoi B sau B apoi A → rămâi tot cu câștigătorul.
3. **Idempotență.** Aceeași modificare primită de două ori: a doua e ignorată (`Wins` dă `false` la egalitate completă).
4. **Livrare garantată în final.** Anti-entropy face ca fiecare modificare să ajungă, mai devreme sau mai târziu, pe fiecare nod.

Din 1–4 rezultă că **toate nodurile ajung la aceleași date**. Formal, fiecare rând e un **registru LWW**, unul dintre cele mai simple **CRDT**-uri (Conflict-free Replicated Data Types).

### 10.7 De ce LWW și nu altă strategie

| Alternativă | Problema |
|-------------|----------|
| **Vector clocks** | Doar **detectează** că a existat un conflict, dar nu decid cine câștigă. Ar mai trebui o regulă de merge sau un utilizator care să aleagă. Prea complex pentru înregistrări simple cheie-valoare. |
| **Master unic** (toate scrierile pe un singur nod) | Nu există conflicte, dar dacă masterul cade nu se mai poate scrie. Se pierde disponibilitatea. |
| **Consens (Raft/Paxos)** | Consistență puternică, dar e nevoie de majoritate. În timpul unei partiții, partea minoritară nu mai acceptă scrieri. Mult mai complex. |
| **Delete-wins** | Variantă validă: o ștergere câștigă mereu. Se obține modificând doar `Lww.Wins`. |

**Dezavantajul asumat al LWW:** din două modificări concurente, una se pierde (cea cu versiune mai mică). E acceptabil pentru că rezultatul reflectă „ultima intenție” și e identic pe toate nodurile. Același model îl folosește **Apache Cassandra**.

---

## 11. Docker Compose

```yaml
services:
  redis:   image: redis:7-alpine
  dw1:     build ./DwNode,  NODE_ID=dw1, PEERS=dw2,dw3, volum dw1-data, port 5001
  dw2:     build ./DwNode,  NODE_ID=dw2, PEERS=dw1,dw3, volum dw2-data, port 5002
  dw3:     build ./DwNode,  NODE_ID=dw3, PEERS=dw1,dw2, volum dw3-data, port 5003
  proxy:   build ./Proxy,   BACKENDS=dw1,dw2,dw3, REDIS=redis:6379, port 8080
```

- **Volume separate** (`dw1-data`, `dw2-data`, `dw3-data`): fiecare nod are baza lui, care supraviețuiește repornirii containerului.
- **Dockerfile multi-stage:** imaginea `sdk:8.0` compilează, iar imaginea finală `aspnet:8.0` doar rulează (mai mică).

### Comenzi utile

| Comandă | Efect |
|---------|-------|
| `docker compose up --build` | construiește și pornește totul |
| `docker compose down` | oprește totul (datele rămân în volume) |
| `docker compose down -v` | oprește totul **și șterge datele** |
| `docker compose stop dw2` | „cade” nodul dw2 |
| `docker compose start dw2` | dw2 revine și își recuperează datele |
| `docker compose logs -f proxy` | log-urile proxy-ului |

---

## 12. Cum se testează fiecare notă

Containerele pornite, `demo.http` deschis în Rider (▶ lângă fiecare cerere).

### Notele 5–7
- Cererea **1** (POST) → `201` cu un `id`.
- Cererea **3** de 3–4 ori → `X-Node` se schimbă: dw1 → dw2 → dw3 → dw1.

### Nota 8
- Cererea **2** de două ori → `X-Cache: MISS`, apoi `HIT`.
- Cererea **4** (PUT), apoi din nou **2** → valoarea nouă (`140 BPM`).
- Aștepți 30s, rulezi **2** → `MISS` (TTL expirat).

### Nota 9
- Cererile **6, 7, 8** → `400`, `400`, `404`.
- `docker compose stop dw2` → cererea **3** merge în continuare (doar dw1 și dw3).
- Cererea **9** (`/proxy/stats`) → dw2 cu `healthy: false` + lista clienților.
- `docker compose start dw2`.

### Nota 10
- Cererile **10** → aceleași date pe toate cele 3 noduri.
- Demonstrația de conflict:
  ```bash
  powershell -ExecutionPolicy Bypass -File .\demo-conflict.ps1
  ```
- Recuperare după cădere:
  1. `docker compose stop dw3`
  2. creezi 2–3 item-uri prin proxy
  3. `docker compose start dw3`
  4. după ~5s, `localhost:5003/internal/items` are toate datele.

---

## 13. Întrebări probabile la susținere

**Unde se stochează datele?**
Fiecare nod are propriul fișier SQLite, într-un volum Docker separat.

**Se inserează în toate bazele simultan?**
Nu. Întâi pe nodul ales de proxy, apoi în câteva milisecunde pe ceilalți (push). Dacă un nod e căzut, primește datele la revenire (anti-entropy).

**Replicarea trece prin proxy?**
Nu, nodurile comunică direct prin rețeaua Docker (`http://dw1:8080`). Proxy-ul ar alege el nodul, iar replicarea trebuie să ajungă la fiecare nod anume.

**De ce oprești rețeaua manual în demo?**
Replicarea durează milisecunde, deci două scrieri „simultane” trimise de mână aproape niciodată nu se suprapun. Partiția face conflictul reproductibil. În producție, situația echivalentă e o întrerupere reală de rețea.

**Ce se pierde la un conflict?**
Modificarea cu versiune mai mică. Este prețul pentru simplitate și disponibilitate.

**Ce e un tombstone?**
Un rând marcat ca șters în loc să fie eliminat. Fără el, un update vechi sosit mai târziu ar recrea rândul.

**De ce nu folosești doar `DateTime.UtcNow` ca versiune?**
Ceasurile nodurilor nu sunt perfect sincronizate. Ceasul hibrid garantează că o modificare făcută după ce ai văzut alta are mereu versiune mai mare.

**Sistemul e consistent?**
Nu imediat, ci **eventual** (eventual consistency). În teorema CAP, sistemul este **AP**.

**Ce se întâmplă dacă Redis cade?**
Proxy-ul ignoră cache-ul și merge direct la noduri. Sistemul funcționează, doar mai lent.

**Ce se întâmplă dacă toate nodurile DW cad?**
Proxy-ul răspunde `503`. Dacă datele sunt în cache, GET-urile pentru ele merg în continuare.

**Cum se procesează cererile concurent?**
Kestrel le rulează în paralel pe thread pool. Citirile din SQLite sunt paralele (mod WAL), iar scrierile sunt serializate cu un `SemaphoreSlim`, ca pasul „compar versiunea → scriu” să fie atomic.

**Ce este `Interlocked`?**
Operații atomice pe numere. Garantează că două fire care incrementează simultan un contor nu pierd nicio incrementare.

---

## 14. Partea teoretică

### 14.1 Ce este un reverse proxy? Exemple

Un **reverse proxy** este un server care stă **în fața** serverelor de aplicație. Primește cererile clienților în locul lor, le trimite la unul din serverele din spate și întoarce răspunsul. Clientul vede o singură adresă și nu știe câte servere există în spate.

**Diferența față de forward proxy:**
- **forward proxy** reprezintă **clientul** (ex. proxy-ul unei firme pentru acces la internet);
- **reverse proxy** reprezintă **serverul**.

**Ce poate face un reverse proxy:**
- load balancing
- caching
- terminare SSL/TLS (decriptarea HTTPS)
- compresie
- ascunderea topologiei interne
- rate limiting, autentificare, WAF (firewall pentru aplicații web)
- rutare după URL

**Exemple:** Nginx, HAProxy, Traefik, Envoy, Apache HTTP Server (`mod_proxy`), Caddy, YARP (Microsoft, pentru .NET), Varnish (orientat pe cache). În cloud: AWS ALB/ELB, Azure Application Gateway, Google Cloud Load Balancing, Cloudflare.

**În laborator:** proxy-ul scris în C# este un reverse proxy cu load balancing, cache, failover și rate limiting per client.

---

### 14.2 Ce este scaling-ul? Tipuri

**Scalabilitatea** este capacitatea unui sistem de a face față unei încărcări crescute prin adăugarea de resurse.

**Scalare verticală (scale up)** – un server mai puternic (mai mult CPU, RAM, disc).
- ✅ simplă, fără modificări în cod
- ❌ limită fizică, cost care crește rapid, punct unic de cădere

**Scalare orizontală (scale out)** – mai multe servere identice în spatele unui load balancer.
- ✅ practic nelimitată, tolerantă la căderi
- ❌ aplicația trebuie să fie **stateless** (starea ținută în DB/Redis); apar probleme de sistem distribuit (consistență, replicare)

**Scalare diagonală** – crești vertical până la un prag, apoi orizontal.

**Auto-scaling** – numărul de instanțe crește sau scade automat după încărcare (ex. Kubernetes HPA, AWS Auto Scaling).

**La baze de date:**
- **Replicare** – copii ale datelor pe mai multe noduri (pentru citiri și reziliență)
- **Sharding / partiționare** – fiecare nod deține doar o parte din date

**În laborator:** scalare orizontală cu 3 noduri DW identice, plus replicarea datelor între ele.

---

### 14.3 Algoritmi de load balancing

**Statici** (nu țin cont de starea serverelor):

| Algoritm | Cum funcționează |
|----------|------------------|
| **Round-Robin** | pe rând: 1, 2, 3, 1, 2, 3… |
| **Weighted Round-Robin** | serverele mai puternice primesc mai multe cereri, proporțional cu ponderea |
| **Random** | server ales aleator |
| **IP Hash** | `hash(IP client) % N` → același client ajunge mereu la același server (sticky sessions) |
| **Consistent hashing** | ca IP hash, dar la adăugarea/eliminarea unui server se remapează doar o mică parte din chei (Cassandra, cache-uri distribuite) |
| **URL hash** | după calea cererii; util pentru cache |

**Dinamici** (țin cont de starea serverelor):

| Algoritm | Cum funcționează |
|----------|------------------|
| **Least Connections** | serverul cu cele mai puține conexiuni active |
| **Weighted Least Connections** | conexiuni active raportate la capacitatea serverului |
| **Least Response Time** | serverul care răspunde cel mai repede |
| **Resource-based** | după CPU/RAM raportate de servere |

**Nivelul de lucru:**
- **L4** (transport) – după IP și port, fără să înțeleagă HTTP; foarte rapid
- **L7** (aplicație) – înțelege HTTP: poate ruta după URL, headere, cookie-uri; poate face cache

**În laborator:** L7, cu Round-Robin (implicit), Least Connections și Random.

---

### 14.4 Caching – ce este, cum funcționează, implementare, cea mai mare problemă

**Cache** = un strat de stocare rapidă (de obicei în memorie) care păstrează copii ale datelor cerute des, ca să nu mai fie citite sau calculate din sursa lentă (bază de date, alt serviciu).

**Cum funcționează:**
1. La o cerere se verifică întâi cache-ul.
2. **Cache hit** – datele sunt acolo → răspuns rapid.
3. **Cache miss** – nu sunt → se citesc din sursă, se salvează în cache, se returnează.

**Unde poate exista cache:**
- browser (headere `Cache-Control`, `ETag`)
- CDN (Cloudflare, Akamai)
- reverse proxy (Nginx, Varnish)
- aplicație, în memorie (`IMemoryCache` în .NET)
- cache distribuit (Redis, Memcached)
- cache-ul intern al bazei de date

**Strategii de citire/scriere:**

| Strategie | Cum funcționează |
|-----------|------------------|
| **Cache-aside (lazy loading)** | aplicația citește din cache; la miss citește din DB și populează cache-ul. *(folosită în laborator pentru GET)* |
| **Read-through** | cache-ul însuși încarcă datele din DB la miss |
| **Write-through** | la scriere se actualizează simultan DB și cache. *(folosită în laborator pentru POST/PUT)* |
| **Write-behind (write-back)** | se scrie în cache, iar în DB asincron, mai târziu (rapid, dar risc de pierdere) |
| **Refresh-ahead** | datele sunt reîmprospătate înainte să expire |

**Eliminarea datelor:**
- **TTL** – expirare după un timp fix
- când cache-ul e plin: **LRU** (cel mai puțin recent folosit), **LFU** (cel mai rar folosit), **FIFO**

**Cea mai mare problemă: invalidarea cache-ului (consistența datelor).**
Când datele din sursă se schimbă, copia din cache devine **învechită (stale)** și utilizatorii pot primi date greșite. E greu de știut **exact când și ce** trebuie invalidat, mai ales:
- în sisteme distribuite, cu mai multe noduri și cereri concurente;
- în situații de cursă: un GET citește valoarea veche, între timp un PUT invalidează cache-ul, apoi GET-ul scrie valoarea veche înapoi în cache.

Phil Karlton spunea că invalidarea cache-ului este una dintre cele mai grele probleme din informatică.

**Soluții:** TTL ca plasă de siguranță, invalidare explicită la scriere, write-through, versionarea cheilor.

**Alte probleme:**
- **Cache stampede** – la expirarea unei chei foarte populare, multe cereri simultane lovesc baza de date deodată
- **Cold start** – cache gol după repornire, deci încărcare mare pe DB
- consumul de memorie

**În laborator:** Redis, cache-aside pentru GET, write-through pentru POST/PUT, invalidare la DELETE, TTL de 30s ca plasă de siguranță.

---

### 14.5 Teorema CAP

Formulată de **Eric Brewer** (2000): un sistem distribuit **nu poate garanta simultan toate trei** proprietățile:

| Literă | Proprietate | Semnificație |
|--------|-------------|--------------|
| **C** | Consistency | toate nodurile văd aceleași date în același moment; orice citire returnează ultima scriere |
| **A** | Availability | orice cerere către un nod funcțional primește un răspuns (nu eroare), chiar dacă nu e cel mai recent |
| **P** | Partition tolerance | sistemul funcționează chiar dacă rețeaua dintre noduri se întrerupe |

Într-un sistem distribuit real, **partițiile de rețea se vor întâmpla**, deci **P este obligatoriu**. Alegerea reală este: **în timpul unei partiții, renunți la C sau la A?**

| Tip | Comportament | Exemple |
|-----|--------------|---------|
| **CP** | refuză cereri ca să nu returneze date inconsistente | ZooKeeper, etcd, HBase, MongoDB (setări implicite) |
| **AP** | răspunde mereu; datele devin consistente ulterior (*eventual consistency*) | Cassandra, DynamoDB, CouchDB, Riak |
| **CA** | posibil doar fără partiții, adică pe un singur nod | o bază relațională clasică pe un singur server |

**Extensia PACELC:**
- dacă există **P**artiție → alegi între **A** și **C**;
- **E**lse (funcționare normală) → alegi între **L**atență și **C**onsistență.

**Sistemul din laborator este AP:**
- în timpul unei partiții, fiecare nod acceptă în continuare citiri și scrieri (**disponibilitate**);
- datele pot diferi temporar între noduri (se renunță la **consistența imediată**);
- după refacerea rețelei, conflictele sunt rezolvate prin LWW și toate nodurile ajung la aceleași date (**eventual consistency**).

Demonstrația `demo-conflict.ps1` arată exact acest comportament: în timpul partiției există 3 stări diferite, iar după reconectare toate nodurile converg.
