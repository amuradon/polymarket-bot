# Forenzní audit: Proč `ParameciumMakerStrategy` v ostrém provozu ztrácí, v čem se zásadně liší od `Utter-Paramecium` (`0x44832d…54c6`) a proč backtest zkresluje realitu

> [!IMPORTANT]
> **Rozsah ověřených dat**: Analýza křížově porovnává všech **`197 293`** historických exekucí referenční peněženky ([0x44832d…54c6/5m](file:///mnt/t7/Polymarket/btc_reverseEngineering/reports/0x44832d0d2ec11187c1e77d786feb15f6a50254c6/5m), `01. 11. – 10. 12. 2026`), všech **`11 200`** ostrých exekucí naší peněženky ([0xcd496fe…ff48/5m](file:///mnt/t7/Polymarket/btc_reverseEngineering/reports/0xcd496fe1284d555bfd50cc64433e0ebdf7e3ff48/5m)), oba uložené běhy v [backtest-history.duckdb](file:///home/amuradon/.local/share/polymarket-bot/backtest-history.duckdb) (`"Paramecium 5m $10000"` s ID `c4adc561` za `27. 11. – 10. 12.` a `"Paramecium Maker nový běh"` s ID `0610506e` za `09. – 10. 12.`), sub-milisekundové L2 `/ws/market` + CEX Parquet archivy v `/data/polymarket/collector/` a všech **`51 933` produkčních CloudWatch logů** z `eu-west-1` (`/polymarket-bot/polymarket-bot-base/bot`).

---

## 1. Manažerské shrnutí: Tři hlavní příčiny selhání

Tvůj odhad o přetrénování na krátké původní období je přesný — je to však jen jeden ze **tří vzájemně provázaných problémů**:

1. **Režimová a latenční iluze v backtestu `"Paramecium 5m $10000"` (`+16 788,02 USD`, `PF = 1,061`)**:
   - **`58,7 %` veškerého zisku (`+9 861,60 USD`)** pochází ze **3 extrémních crashových dnů (`03. – 05. 12. 2026`, propad BTC o `-28 %`, 3,5× vyšší 1s volatilita)**, na nichž jsme strategii ladili a které navíc běžely pod **syntetickou `EMPIRICAL` latencí** (reálná telemetrie [order_latency_2026-12-05.parquet](file:///data/polymarket/collector/latency/order_latency_2026-12-05.parquet) začíná až `05. 12. 18:12:36 UTC`). Referenční `Utter-Paramecium` za tytéž 3 dny vydělal jen `+653,21 USD` čistého (`+283,15 USD` hrubého).
   - Na posledních 3 dnech (`08. – 10. 12.`) tentýž backtest `"Paramecium 5m $10000"` vydělal **`+1 504,51 USD` v `267` trzích, kdy náš ostrý bot NEBĚŽEL** (a v `order_latency` tak byly jen klidné 10s `PROBE` vzorky s mediánem `46–72 ms`), zatímco **ve všech `5 z 5` časových oken (`404` trhů), kdy náš ostrý bot BĚŽEL** (a přehrávaly se reálné `319–496 ms` `LIVE_ORDER` latence a 4s HTTP 500 timeouty), **prodělal i samotný backtest `-774,62 USD`**!

2. **Zásadní architektonický rozdíl oproti `Utter-Paramecium` (`+2 279,84 USD` čistého za `08. – 10. 12.` vs. našich `-367,10 USD`)**:
   - Sub-milisekundové spárování `12 472` obchodů z `09. – 10. 12.` s přesným stavem CLOB L2 knihy `30 ms` před obchodem prokázalo, že **`Utter-Paramecium` NENÍ směrový Gaussovský CEX model, který „přetlačuje“ Polymarket orderbook, nýbrž pasivní L2 market-maker ukotvený k tržnímu středu (`L2 Mid - 1,2c až -2,4c`) s masivní alokací do nízkogammových křídel (`01–14c` a `96–99c` tvoří `42,4 %` jeho objemu) a hlubokých panických bidů (`2–6c` pod `best_bid`)**.
   - Kdykoli náš tenkoocasý Gaussovský CEX model `P_gauss` souhlasil s tržním `L2 Mid` v pásmu `<= +5c` (`66,5 %` našeho ostrého objemu na `09. – 10. 12.`), **náš ostrý bot VYDĚLAL `+391,36 USD` hrubého**. Ve zbylých **`33,5 %` objemu (`14 222` akcií), kde náš `P_gauss` ustřelil o `> +5c` nad Polymarket `L2 Mid`** (průměrně `+11,6c` nad fill cenou — kombinace skutečného `0,2–10s` informačního předstihu takerů před našimi čistě *trade-only* spot feedy a chybné tenkoocasé kalibrace našeho `P_gauss`, podrobně rozebraná včetně 5 ověřitelných hypotéz v sekci **3.1.1**), se náš 4stupňový žebřík natlačil na `Mid - 0,66c`, odmítl zrušit kotace (`pCancelSide` byl stále vysoko) a **prodělal `-690,28 USD` hrubého (`-4,85 c/akcii`)** — zatímco `Utter-Paramecium` zůstal pasivně pod tržním `L2 Mid` (`Mid - 1,31c`) a ve stejných situacích **vydělal `+357,10 USD`**!
   - K tomu se přidává **5 konkrétních matematických chyb v naší strategii**: (a) neškálovaný `underweightEdgeSkew = 0,030` + záporný `effectiveKeepEdgeMargin` (`-0,80c`) chytající padající nože v pásmu `15–55c` (`-414,67 USD` v Live / `-570,23 USD` v BT), (b) **`+67%` skok rozptylu nahoru při přechodu `tau = 60,01s -> 59,99s`** (`twapEffectiveLagSec = 48,0s` místo spojitých `40,0s`), který v poslední minutě uměle nafukuje cenu prohrávajících outsiderů o `+4 až +7c`, (c) zakázané extrémy `1c` a `99c` + neškálovaný `overweightEdgeSkew = 0,075` dusící ziskové pásmo `96–99c` (`2,7 %` našeho objemu vs. `20,1 %` u `REF`), (d) hustá `4×1c` zeď na BBO (`3–4` stupňové sweepy prodělaly `-613,90 USD`, zatímco `1`stupňové filly vydělaly `+445,99 USD` v BT / `+157,03 USD` v Live vs. `84,6 %` jednostupňových fillů u `REF`) a (e) `+1c` impulsní přískok + `peerExodus` (`13` WebSocket odpojení `code=1013 slow consumer` kvůli `requiresAllBookMutations() = true`).

3. **Proč `"Paramecium Maker nový běh"` (`+130,31 USD`) vypadal lépe než ostrý běh (`-191,20 USD` čistého / `-299,53 USD` hrubého za `09. – 10. 12.`) — Kritický bug osiřelých fillů (`7 945` ztracených akcií!)**:
   - **Iluze vypnutého okna (`+342,90 USD`)**: Dne `09. 12.` mezi `07:20–14:15 UTC` (`7h05m`, `84` trhů) byl náš ostrý bot vypnutý (`0 USD`), ale backtest `"Paramecium Maker nový běh"` v tomto okně (na rychlých `72ms` probe latencích) vydělal **`+342,90 USD`**. Na přesně stejných **`167` trzích, kde od `09. 12. 18:00 UTC` běžela včera nasazená verze `v1.6.3` (`93144df`)**, **prodělal i samotný backtest `-117,59 USD` hrubého** (ostrý běh `-242,92 USD` hrubého / `-183,38 USD` čistého po započtení `+59,54 USD` maker rebate).
   - **Kritický exekuční bug v `LiveOrderExecutionManager` + `StrategyTradingEngine` (`-125,33 USD` dodatečné ztráty v `v1.6.3`)**: Kompletní spárování CloudWatch logů (`9 077` záznamů `Opened LIVE position`) s on-chain exekucemi (`11 070` obchodů) odhalilo, že kdykoli rychlý `DELETE /order(s)` (`~40–90 ms` RTT) dorazí na CLOB těsně po spárování naší maker objednávky, ale **dříve než `/ws/user` doručí zprávu `TRADE` (`100–1 500 ms` zpoždění)**, burza vrátí `"already matched"` nebo prázdné `not_canceled: {}`. Náš [LiveOrderExecutionManager.java](file:///home/amuradon/dev/polymarket-bot/bot/src/main/java/cz/polymarket/bot/engine/LiveOrderExecutionManager.java#L1693-L1705) v tu chvíli **okamžitě smaže `clobToOwner` a pošle strategii `"CANCELLED"`**! Pozdní `/ws/user` `TRADE` pak v [StrategyTradingEngine.java](file:///home/amuradon/dev/polymarket-bot/bot/src/main/java/cz/polymarket/bot/engine/StrategyTradingEngine.java#L1552-L1557) nenajde vlastníka (`resolveOwner == null`) a **spadne pod stůl**: `CoreTradingEngine` o koupených akciích vůbec neví, nepřičte je do limitu `maxNetImbalanceShares = 40` a okamžitě znovu dokotuje prázdný slot — takže v realitě nakoupil až **`100,0` akcií na jednu stranu** (`84,4 %` trhů ve `v1.6.3` mělo osiřelé filly, celkem **`4 327` akcií = `18,4 %` veškerého objemu `v1.6.3`**!), skryl tyto ztráty z dashboardu a v trhu `btc-updown-5m-1796850900` dokonce **nechal na blockchainu nevyzvednutých `10,00 USD` vítězných tokenů** (protože o pozici nevěděl a nenaplánoval `REDEEM`). Včerejší zrychlení rušení (`Fáze 1–4`) tento závod nechtěně zdvojnásobilo z `9,2 %` (`v1.6.1`) na **`18,4 %` (`v1.6.3`)**.

---

## 2. Režimový rozpad: Přetrénování na krach `03. – 05. 12.` a past `LIVE_ORDER` latencí

### 2.1 Denní a režimové porovnání `Utter-Paramecium` (`40` dní, `197 293` obchodů) vs. `"Paramecium 5m $10000"` vs. Náš ostrý účet

| Období / Režim (UTC) | Trhů (`REF`) | `REF` Obchodů | `REF` Hrubé PnL | **`REF` Čisté PnL** | `REF` Párové PnL (`c/pár`) | `REF` Směrové PnL | `BT $10k` Hrubé PnL (`0` fee) | `Náš LIVE` Čisté PnL |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| **`01. 11. – 26. 11.` (Před BT)** | 3 960 | 122 146 | `+7 024,79 USD` | **`+4 641,47 USD`** | `-23 833,79 USD` (`-3,44c`) | `+30 858,58 USD` | — | — |
| **`27. 11. – 02. 12.` (Klidný IS)** | 1 579 | 39 666 | `+3 033,08 USD` | **`+3 325,08 USD`** | `+2 069,31 USD` (`+1,25c`) | `+963,77 USD` | `+3 941,00 USD` | — |
| **`03. 12. – 05. 12.` (BTC `-28%` krach)** | 864 | 18 168 | `+283,15 USD` | **`+653,21 USD`** | `+6 413,70 USD` (`+8,54c`) | `-6 130,56 USD` | **`+9 861,60 USD` (`58,7 %`!)** | — |
| **`06. 12. – 07. 12.` (Po krachu)** | 576 | 7 637 | `+956,08 USD` | **`+1 125,79 USD`** | `-2 081,29 USD` (`-5,72c`) | `+3 037,37 USD` | `+2 155,70 USD` | `+150,10 USD` *(jiná str.)* |
| **`08. 12. 2026`** | 288 | 3 892 | `+586,01 USD` | **`+676,67 USD`** | `-905,94 USD` (`-4,25c`) | `+1 491,95 USD` | `+575,59 USD` | **`-175,90 USD`** |
| **`09. 12. 2026`** | 287 | 4 322 | `+686,34 USD` | **`+808,48 USD`** | `+74,24 USD` (`+0,38c`) | `+612,10 USD` | `+282,05 USD` | **`-161,28 USD`** |
| **`10. 12. 2026` *(do `07:50`)* ** | 94 | 1 462 | `+749,87 USD` | **`+794,69 USD`** | `-112,46 USD` (`-1,49c`) | `+862,33 USD` | `-27,90 USD` | **`-29,92 USD`** |
| **Poslední 3 dny (`08. – 10. 12.`)** | **669** | **9 676** | **`+2 022,22 USD`** | **`+2 279,84 USD`** | **`-944,16 USD` (`-1,78c`)** | **`+2 966,38 USD`** | **`+829,73 USD`** | **`-367,10 USD`** |

### 2.2 Důkaz extrémní citlivosti na latenci uvnitř `"Paramecium 5m $10000"` (`08. – 10. 12.`)

Protože [ReplayClobLatencyModel.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/engine/ReplayClobLatencyModel.java#L193-L199) upřednostňuje skutečné `LIVE_ORDER` vzorky (okno `5 s`) před 10s kanárkovými `PROBE` vzorky (okno `20 s`), choval se backtest `"Paramecium 5m $10000"` na `08. – 10. 12.` zcela odlišně podle toho, zda náš ostrý bot právě běžel:

- **Když byl náš ostrý bot VYPNUTÝ (`267` trhů — přehrávaly se jen klidné `46–72 ms` `PROBE` vzorky)**:
  - `08. 12. 00:00–15:10` (`183` trhů): `BT $10k` vydělal **`+744,57 USD`** (`+4,07 USD/trh`).
  - `09. 12. 07:20–14:15` (`84` trhů): `BT $10k` vydělal **`+759,94 USD`** (`+9,05 USD/trh`).
  - *(A v `9` trzích `10. 12. 07:55–08:40` po vypnutí ostrého bota vydělal dalších **`+99,84 USD`**!)*
- **Když byl náš ostrý bot ZAPNUTÝ (`404` trhů — přehrávaly se reálné `319–496 ms` `LIVE_ORDER` špičky a 4s HTTP 500 timeouty)**:
  - **Všech `5 z 5` oken v `BT $10k` skončilo ve ztrátě, celkem `-774,62 USD` (`-1,92 USD/trh`)**: `-168,98 USD` (`08. 12. 15:15–23:55`), `-259,30 USD` (`09. 12. 00:00–07:15`), `-46,08 USD` (`09. 12. 14:20–17:55`), `-172,51 USD` (`09. 12. 18:00–23:55`) a `-127,74 USD` (`10. 12. 00:00–07:50`).
  - Přitom referenční **`Utter-Paramecium` na úplně stejných `404` trzích a na stejném Polymarket CLOBu vydělal `+1 172,07 USD` hrubého (`+1 330,31 USD` čistého)**!

---

## 3. Co děláme špatně a jinak než `Utter-Paramecium` (`0x44832d…54c6`)

```mermaid
flowchart TD
    subgraph REF["Referenční peněženka Utter-Paramecium (0x44832d)"]
        R1["Ukotvení k reálnému Polymarket L2 orderbooku\n(vždy pasivně L2 Mid - 1.2c až -2.4c)"]
        R2["42.4 % objemu v extrémních křídlech (01-14c a 96-99c)\n+ hluboké panické bidy 2-6c pod best_bid (+24c/sh)"]
        R3["84.6 % fillů pouze 1 cenový stupeň\n(žádná 4x1c zeď na BBO, nízký churn, vysoký limit až 150-275 sh)"]
        R1 --> R2 --> R3
    end
    subgraph OUR["Naše současná ParameciumMakerStrategy"]
        O1["Tenkoocasý CEX Gaussův model přetlačuje L2 Mid:\nkdyž P_gauss > L2 Mid + 5c, tlačí 4x1c zeď na BBO a NERUŠÍ (-690 USD!)"]
        O2["Neškálovaný underweightEdgeSkew = 0.030 (-0.80c keepEdge)\nchytá padající nože v 15-55c (-415 USD Live / -570 USD BT)"]
        O3["+67 % skok rozptylu v tau = 60s (lag 48s -> 40s)\n+ blokace 1c/99c a 0.075 overweight skew dusí 96-99c (jen 2.7 % objemu)"]
        O1 --> O2 --> O3
    end
```

### 3.1 Chyba č. 1 (Hlavní příčina ztrát `-690,28 USD`): Přetlačování Polymarket L2 středu přehnaně sebejistým Gaussovským CEX modelem

Spárovali jsme `12 472` exekucí `REF` a `OUR_LIVE` z `09. – 10. 12.` na sub-milisekundové L2 BBO `30 ms` před obchodem a porovnali náš teoretický `P_gauss` (vyhodnocený v čase rozhodnutí takera `t_match - 200 ms`) se skutečným tržním středem Polymarketu `L2 Mid = (BestBid + BestAsk) / 2`:

| Vztah našeho `P_gauss` k Polymarket `L2 Mid` | `REF` Podíl objemu | `REF` Odstup `Mid - Px` | `REF` Hrubé PnL (`c/akcii`) | `Náš LIVE` Podíl objemu | `Náš LIVE` Odstup `Mid - Px` | **`Náš LIVE` Hrubé PnL (`c/akcii`)** |
| :--- | ---: | :---: | ---: | ---: | :---: | ---: |
| **`P_gauss < L2 Mid - 5c`** *(model říká „drahé“)* | `17,5 %` (`15 226 sh`) | **`+1,94 c`** | **`+236,83 USD` (`+1,56 c`)** | `13,5 %` (`5 723 sh`) | `+1,41 c` | **`+143,08 USD` (`+2,50 c`)** |
| **`|P_gauss - L2 Mid| <= 5c`** *(shoda s trhem)* | `62,0 %` (`53 827 sh`) | **`+1,16 c`** | **`+872,17 USD` (`+1,62 c`)** | `53,0 %` (`22 472 sh`) | `+0,93 c` | **`+248,28 USD` (`+1,10 c`)** |
| **`P_gauss > L2 Mid + 5c`** *(model křičí „levné!“)* | `20,4 %` (`17 708 sh`) | **`+1,31 c`** | **`+357,10 USD` (`+2,02 c`)** | **`33,5 %` (`14 222 sh`)** | **`+0,66 c`** | **`-690,28 USD` (`-4,85 c`)** |

**Co se zde přesně děje v kódu ([ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java#L783-L794))**:
- Kvůli kombinaci normálního rozdělení bez tlustých chvostů (`fat tails`), podstřelené podlahy volatility `minSigma1sBps = 0,28` (reálná 1s volatilita je `0,85–1,15 bps`) a `twapEffectiveLagSec = 48,0` (podhodnocuje analytický rozptyl o `40 %` poblíž `tau = 60 s`) vrací náš `P_gauss` např. `0,78`, zatímco Polymarket `L2 Mid` se už obchoduje na `0,64` (protože trh započítává riziko skoku nebo už na Polymarketu/futures probíhá informovaný výprodej).
- Protože `P_gauss` (`0,78`) leží `+14c` nad trhem, přestane `fairBidCent` jakkoli brzdit naši kotaci, `binaryGammaFactor(0,78)` se zmenší a naše 4stupňová zeď se přilepí těsně pod `best_bid` (`Mid - 0,66c`). Ještě horší je, že když informovaný prodejce začne knihu vysypávat dolů, podmínka rušení `edgeLost = (pCancelSide - slotPx) < effectiveKeepEdge` **vůbec nesepne** (`0,78 - 0,63 = +0,15 >> keepEdge`), takže všechny 4 naše stupně zůstanou viset v knize a nechají se smést (`-396,68 USD` dne 9. 12. a `-293,60 USD` dne 10. 12. = **`-690,28 USD`**!).
- Naopak `Utter-Paramecium` kotuje v **každém** režimu s pasivním polštářem pod skutečným `L2 Mid` (`Mid - 1,16c` až `-1,94c`) — dokonce i když náš `P_gauss` leží `-15,6c` pod jeho nákupní cenou, vydělává `+236,83 USD`!

#### 3.1.1 Odkud berou takeři informační předstih před našimi CEX spot streamy? Empirický markout a 5 ověřitelných hypotéz (`H1–H5`)

Pro přesné rozlišení toho, zda se CEX spot hýbal **už před naším fillem** nebo až **po našem fillu**, jsme spárovali všechny naše ostré exekuce z `09. – 10. 12.` (`t_match = t_polygon - 1 085 ms`) s Parquet archivy `Binance Spot aggTrades` a `Coinbase Spot trades` v oknech před rozhodnutím takera (`t_match - 200 ms`, před `~180ms` speed bumpem) i po spárování (`+500 ms`, `+2 s`, `+10 s`):

| Skupina ostrých fillů (`09.–10. 12.`) | Počet (`Akcie`) | Hrubé PnL | Pohyb `Binance Spot` **před** rozhodnutím takera `[-2 s .. -200 ms]` | Pohyb během `200ms` speed bumpu `[-200 ms .. 0]` | Pohyb **po** spárování `[0 .. +500 ms]` | Pohyb **po** spárování `[0 .. +2 s]` | Pohyb **po** spárování `[0 .. +10 s]` |
| :--- | ---: | ---: | :---: | :---: | :---: | :---: | :---: |
| **Ztrátové filly (`LOSE_FILLS`)** | `1 728` (`12 664,5 sh`) | `-4 910,48 USD` | **`-2,95 USD`** | `-0,63 USD` | **`-1,47 USD`** | **`-3,35 USD`** | **`-6,48 USD`** |
| **Ziskové filly (`WIN_FILLS`)** | `1 919` (`15 148,8 sh`) | `+4 814,43 USD` | **`-3,09 USD`** | `-0,49 USD` | **`-1,44 USD`** | **`-2,48 USD`** | `-0,88 USD` |

> [!NOTE]
> **Co tabulka dokazuje**: Platí **oba jevy současně**:
> 1. **Skutečný prediktivní předstih takerů na horizontu `0,5–10 s` (`H1–H4`)**: I poté, co už taker překonal `~180ms` Polymarket speed bump a spároval naši kotaci v `t_match = 0`, pokračuje `Binance Spot` v pohybu **proti naší pozici** o dalších **`-1,47 USD` během prvních `500 ms`**, **`-3,35 USD` do `2 s`** a **`-6,48 USD` do `10 s`** u ztrátových obchodů! Takeři tedy prokazatelně disponují signálem, který předbíhá námi odebírané spotové *obchody* (`aggTrade` / `matches`).
> 2. **Slepota našeho přestřeleného `P_gauss` vůči již probíhajícímu pohybu (`H5`)**: Už v okně `[-2 s .. -200 ms]` klesl spot průměrně o **`-2,95 USD`**, ale protože `P_gauss` seděl `+11,6 c` nad tržním `L2 Mid`, pokles o `-3 USD` (`~2–4 c`) vůbec nestačil ke spuštění našeho `edgeLost` cancelu.

**Pět konkrétních hypotéz zdrojů předstihu takerů a exaktní postup jejich ověření (abychom byli včas informovaní i my)**:

| # | Hypotéza zdroje informačního předstihu | Fyzikální / mikrostrukturní mechanismus | Jak hypotézu exaktně ověříme v našich datech / kolektoru |
| :- | :--- | :--- | :--- |
| **`H1`** | **Perpetual Futures vedou cenotvorbu před Spotem (`Binance USD-M BTCUSDT Perp`, `Bybit Perp`, `OKX Swap`)** | Globální pákový HFT tok má na perpetual futures `5–10×` vyšší likviditu a nižší taker fee než na Coinbase/Kraken Spotu. Agresivní institucionální objednávka nejprve pohne perp knihou a spot ji dohání s prodlevou `50–1 500 ms` přes perp-spot arbitráž (zatímco HFT taker pošle příkaz na Polymarket souběžně s perp impulsem). | **Okamžitě ověřitelné**: V `/data/polymarket/collector/binance/futures/BTCUSDT/aggTrades/` již máme Parquet archivy do `04. 12.`; přes existující skript v `scripts/` dotáhneme `05.–10. 12.` a změříme v ms lead-lag `Binance Perp` vůči `Binance Spot` a našim toxickým fillům. |
| **`H2`** | **Repricing CEX L1/L2 knihy bez obchodu (`@bookTicker` Microprice & Book Imbalance vs. naše čistě `trade-only` streamy)** | Dnes odebíráme na všech 3 burzách **výhradně uskutečněné obchody** (`Coinbase matches`, `Kraken trade`, `Binance Spot aggTrade`). Jenže `50–500 ms` před prvním obchodem přes spread nejprve market-makeři na CEX stáhnou bid hloubku a navrší ask hloubku — `microprice = (bid*askQty + ask*bidQty) / (bidQty + askQty)` padá dřív, než padne jediný spotový `trade`! Navíc `Binance Perp @bookTicker` i `Binance Spot @bookTicker` jsou real-time event-driven (bez 100ms batchingu perp `aggTrades`). | **Připraveno v kódu**: `BinanceStreamConnector.startBookTickerStreams` v `connector` již existuje (v `DataCollectorService` je defaultně vypnutý). Zapneme sběr `Binance Spot @bookTicker` + `Binance Perp @bookTicker` (+ `Coinbase ticker`) na `24–48 h` a změříme lead-time `microprice` před `aggTrade` na horizontu `100 ms – 2 s`. |
| **`H3`** | **Geografická latence detekce (`Tokyo / US-East -> eu-west-1 Dublin` vs. přímá kolokace takerů + `eu-west-2` Londýn)** | Z Tokia (`Binance`) letí paket do Dublinu (`eu-west-1`) `~105–115 ms` a náš `DELETE` zpět do Londýna (`eu-west-2`) dalších `~15–45 ms`. Taker s detekčním uzlem přímo v Tokiu (`< 2 ms` k Binance) / N. Virginii (`< 2 ms` ke Coinbase) posílající příkaz přímo do Londýna má čistý fyzikální náskok `15–40 ms` (a při frontě na CLOBu předběhne i `~180ms` speed bump). | **Připraveno v `infra/`**: Přesun produkční EC2 z fallbacku `eu-west-1` (Dublin) do primárního **`eu-west-2` (Londýn)** okamžitě srazí CLOB RTT o `~12–15 ms`; nad to lze změřit přínos lehkého UDP/WS signálového relé přímo v `ap-northeast-1` / `us-east-1`. |
| **`H4`** | **Vlastní mikrostruktura Polymarketu a křížový tok ze souběžného `15m` BTC (a `ETH`/`SOL`) trhu** | Informovaní účastníci vysypávají souběžně `15m` i `5m` BTC trh na Polymarketu, případně kaskáda `last_trade_price` (`event_code = 3`) na Polymarketu začne o desítky/stovky ms dříve na sousední cenové hladině nebo na `15m` knize, kterou dnes `5m` strategie ignoruje. | **Okamžitě ověřitelné offline**: Kompletní Parquet data `btc-updown-15m` i `btc-updown-5m` (`event_code = 2, 3, 4`) za `27. 11. – 10. 12.` máme na disku — spočítáme předstih `15m` a `5m` Polymarket trade-flow imbalance (`OFI`) před našimi filly. |
| **`H5`** | **Kalibrační chyba tenkoocasého `P_gauss` vůči empirické fat-tail pravděpodobnosti (`L2 Mid`)** | Kvůli skokové kurtoze BTC (`fat tails`), podstřelené `minSigma1sBps = 0,28` a `lag = 48 s` přestřeluje `P_gauss` reálnou pravděpodobnost výhry v pásmu `65–90c` o `+5 až +15 c`. Samotný Polymarket `L2 Mid` (agregující desítky nezávislých botů s fat-tail modely) má přitom výrazně nižší Brierovo skóre než náš `P_gauss`. | **Okamžitě ověřitelné offline**: Na všech `3 960+` historických svíčkách vyhodnotíme empirickou kalibrační křivku (skutečná četnost výher vs. `P_gauss` a vs. `L2 Mid`) a nahradíme slepé přetlačování `L2 Mid` Bayesovskou fúzí `L2 Mid` + rychlé CEX `microprice` delty. |

### 3.2 Chyba č. 2: Neškálovaný `underweightEdgeSkew = 0,030` a záporný `keepEdge` (`-0,80c`) chytající padající nože

- Poznámka k mýtu o párování pod `1,00 USD`: Čtyřicetidenní historie dokazuje, že `Utter-Paramecium` **NEPOUŽÍVÁ** strop `VWAP_opp + bid <= 1,00 USD` — v `Nov 01–26` měl párové PnL `-23 833,79 USD` (`-3,44 c/pár`) při celkovém čistém zisku `+4 641,47 USD`, a na `08. – 10. 12.` porušovalo `51,3 %` jeho `UNDERWEIGHT` obchodů hranici `1,00 USD` (při součtu `> 1,15 USD` dokonce vydělal `+255,57 USD` na obratech trendu!). Naopak naše `UNDERWEIGHT` obchody v `BT_new` i `OUR_LIVE` prodělaly `-205,54 USD` resp. `-126,28 USD` **i tehdy, když podmínku `VWAP_opp + px <= 1,00 USD` splňovaly**!
- Skutečným viníkem je [ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java#L1774-L1782): při `uSide = -1,0` (`UNDERWEIGHT`) odečítá `invShift = -0,030` plné `3,0 c` z požadovaného edge bez ohledu na Gammu a sráží `effectiveKeepEdgeMargin` na **`-0,008` (`-0,80 c`)**, takže bot odmítá rušit kotace na padající straně, dokud neklesnou pod samotnou fair value!
- Důsledek na oknech `W2–W4` (`211` trhů): zatímco stavy `FLAT` (`+102,90 USD` Live / `+83,10 USD` BT) a `OVERWEIGHT` (`+215,53 USD` Live / `+359,75 USD` BT) **vydělávaly**, stav **`UNDERWEIGHT` prodělal `-414,67 USD` v Live a `-570,23 USD` v `BT_new`** (téměř výhradně ve vysokogammovém pásmu `15–55c`, zatímco `Utter-Paramecium` posílá `55,1 %` `UNDERWEIGHT` objemu do bezpečných křídel `<= 14c` a `>= 86c`).

### 3.3 Chyba č. 3: `+67%` skok rozptylu v `tau = 60 s` + nízký limit pozice (`40` vs. `150–275` akcií)

- V [ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java#L784-L813) je v čase `tau = 60,01 s` rozptyl `(60,01 - 48,0) * sig1s^2 = 12,01 * sig1s^2`, ale o 20 milisekund později v `tau = 59,99 s` skočí na `sig1s^2 * 60^3 / 10800 = 20,0 * sig1s^2` (**skok rozptylu o `+66,6 %` nahoru**, protože analytická spojitost vyžaduje `twapEffectiveLagSec = 40,0 s`, nikoli `48,0 s`, na které se parametr přetrénoval na krachi `03.–05. 12.`)!
- Tento umělý skok rozptylu přesně v `T+4:00` vystřelí modelovou pravděpodobnost prohrávajícího outsidera (`15–44c`) o **`+4 až +7 centů` nahoru** — právě ve chvíli, kdy už máme na vítězném favoritovi vyčerpaný malý limit `maxNetImbalanceShares = 40` (`Utter-Paramecium` drží `p90 = 150` akcií, `max = 275` akcií). Zatímco průměrná nákupní cena `Utter-Paramecium` ke konci svíčky plynule roste za vítězem (`0,49 -> 0,53 -> 0,58 -> 0,67`, v okně `60–30 s` zisk `+336,73 USD`), naše průměrná cena v `60–30 s` **padá z `0,58` na `0,31–0,34`** a nakupuje umírající outsidery se ztrátou `-14,77 c/akcii`!

### 3.4 Chyby č. 4, 5 a 6: Zablokovaná křídla (`01–14c` a `96–99c`), hustý `4×1c` žebřík a `peerExodus` (`code=1013`)

| Cenové pásmo nákupu | `REF` (`08.–10. 12.`) Podíl akcií | `REF` Čisté PnL (`c/akcii`) | `Náš LIVE` (`W2–W4`) Podíl akcií | `Náš LIVE` Hrubé PnL (`c/akcii`) | Proč se chováme opačně |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`0,01 – 0,14` *(levné loterie)*** | **`22,3 %`** | **`+455,98 USD` (`+1,36 c`)** | `7,9 %` | `-25,38 USD` (`-1,06 c`) | Blokujeme `1c` (`minQuotePrice = 0,02`), nakupujeme jen `10–14c` při pádu |
| **`0,15 – 0,55` *(střední Gamma)*** | `36,9 %` | `+1 537,65 USD` (`+2,76 c`) | `45,8 %` | **`-254,48 USD` (`-1,83 c`)** | `underweightEdgeSkew = 0,030`, `+67%` skok v `60s`, `+1c` dead-cat impulsy |
| **`0,56 – 0,85` *(drahý střed)*** | **`20,6 %`** | `-147,26 USD` (`-0,47 c`) | **`43,6 %`** | `+164,89 USD` (`+1,25 c`) | `P_gauss > L2 Mid + 5c` nás cpe právě do `60–85c`, kterým se `REF` vyhýbá |
| **`0,96 – 0,99` *(jistí vítězové)*** | **`20,1 %`** | **`+433,47 USD` (`+1,43 c`)** | **`2,7 %`** | `+18,72 USD` (`+2,31 c`) | Blokujeme `99c` (`maxQuotePrice = 0,98`) + `overweightEdgeSkew = 0,075` utne bidy nad `92c`! |

- **Hustá `4×1c` zeď vs. hluboké panické bidy**: Na oknech `W2–W4` naše **jednostupňové filly (`1` rung) VYDĚLALY `+157,03 USD` v Live (`+445,99 USD` v `BT_new`)**, zatímco vícestupňové průstřely (`2–4` stupně najednou) **prodělaly `-253,28 USD` v Live (`-613,90 USD` u `3–4` stupňů v `BT_new`)**. `Utter-Paramecium` má **`84,6 %` jednostupňových fillů** a dne `10. 12.` vydělal **`+561,36 USD` (`+21,10 c/akcii`) na hlubokých bidech `2–6c` pod aktuálním `best_bid`**, kterými chytá krátkodobé panické výprodeje v řídké knize.
- **Kontraproduktivní `+1c` impulsní přískok a `peerExodus`**: Přískok `bestBid + 1c` při 2s odrazu ([ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java#L1127-L1135)) nakupoval na `10. 12.` falešné „dead-cat bounce“ odrazy (`-95,98 USD`, `-6,77 c/akcii`). Zároveň `peerExodus` nerozlišuje spárování cizích objednávek (které nás posouvá na špičku FIFO fronty!) od jejich rušení, v kombinaci s `200 ms` přeceňováním stornoval za letu `~20 %` našich vlastních `POST` příkazů (`14 131` `ALREADY_CANCELED` dne 9. 12. + `109` chyb `HTTP 429`) a přepnutí `requiresAllBookMutations() = true` způsobilo v CloudWatch **`13` odpojení `/ws/market` s chybou `code=1013 (slow consumer: send buffer full)`**!

---

## 4. Proč `"Paramecium Maker nový běh"` (`+130,31 USD`) vypadal lépe než ostrý provoz (`-191,20 USD`)

### 4.1 Přesný rozpad po produkčních oknech z CloudWatch (`08. 12. 15:15 – 10. 12. 08:40 UTC`)

| Skutečné UTC okno na EC2 (ověřeno z CloudWatch) | Trhů | Verze a ostré parametry | `REF` Čisté PnL | `BT nový běh` Hrubé PnL | `LIVE` On-Chain Hrubé PnL | `LIVE` Rebates | **`LIVE` Čisté PnL** | `CloudWatch Engine` Známé PnL | **Osiřelé LIVE akcie (`%`) a jejich PnL** |
| :--- | ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`W1a`: `08. 12. 15:15–23:55`** | 105 | `v1.6.1` (`lot=6, cap=25`) | `+164,45 USD` | — | `-170,40 USD` | `+45,89 USD` | **`-124,52 USD`** | *(W1 celkem:* | *(W1 celkem: `2 936,9 sh` =* |
| **`W1b`: `09. 12. 00:00–07:15`** | 88 | `v1.6.1` (`lot=6, cap=25`) | `+85,94 USD` | `-111,38 USD` | `-203,28 USD` | `+38,76 USD` | **`-164,53 USD`** | *`-375,75 USD`)* | *`9,2 %`, `+2,06 USD`)* |
| **`OFF`: `09. 12. 07:20–14:15`** | **84** | **BOT VYPNUTÝ (`7h05m`)** | `+437,11 USD` | **`+342,90 USD`** | **`0,00 USD`** | `0,00 USD` | **`0,00 USD`** | `0,00 USD` | `0,0 sh` |
| **`W2`: `09. 12. 14:20–17:55`** | 44 | `v1.6.2` (`lot=10, cap=40`) | `+303,37 USD` | `-9,80 USD` | `+146,67 USD` | `+10,04 USD` | **`+156,71 USD`** | `+29,26 USD` | **`680,8 sh` (`15,7 %`), `+117,42 USD`** |
| **`W3`: `09. 12. 18:00–23:55`** | **72** | **`v1.6.3` (`93144df`, `10/40`)** | `-18,09 USD` | **`-71,08 USD`** | **`-172,82 USD`** | `+19,36 USD` | **`-153,46 USD`** | `-164,08 USD` | **`1 542,1 sh` (`19,4 %`), `-8,74 USD`** |
| **`W4`: `10. 12. 00:00–07:50`** | **95** | **`v1.6.3` (`93144df`, `10/40`)** | `+794,64 USD` | **`-46,51 USD`** | **`-70,10 USD`** | `+40,18 USD` | **`-29,92 USD`** | `-52,50 USD` | **`2 784,9 sh` (`18,0 %`), `-17,60 USD`** |
| **`Post`: `10. 12. 07:55–08:40`** | 9 | Bot vypnut `07:53:42` | — | `+26,18 USD` | — | — | — | — | — |
| **Součet `09. – 10. 12.`** | **392** | — | **`+1 602,97 USD`** | **`+130,31 USD`** | **`-299,53 USD`** | **`+108,34 USD`** | **`-191,19 USD`** | **`-187,32 USD`*** | **`5 007,8 sh` (`W2–W4`)** |

### 4.2 Mechanismus produkčního bugu osiřelých fillů (`7 944,7` ztracených akcií)

```mermaid
sequenceDiagram
    participant T as Arbitrážní Taker
    participant CLOB as Polymarket CLOB
    participant MGR as LiveOrderExecutionManager
    participant STE as StrategyTradingEngine
    participant CTE as CoreTradingEngine

    T->>CLOB: t = 0 ms: Vykoupí naši ležící Maker objednávku 0xABC (10 sh)
    CLOB-->>STE: t = 15 ms: /ws/market L2 změna (nebo CEX pohyb) -> strategie volá cancelOrdersBatch()
    MGR->>CLOB: t = 16 ms: DELETE /orders [0xABC]
    CLOB-->>MGR: t = 65 ms: HTTP 200 not_canceled={"0xABC": "already matched"} (nebo prázdné {})
    Note over MGR,CTE: BUG: isAlreadyGoneFromBook() / isCanceled() == true!<br/>MGR okamžitě smaže clobToOwner[0xABC] a pošle "CANCELLED"!
    MGR->>CTE: ExecutionReport("CANCELLED") -> CTE smaže TrackedOrder a uvolní slot!
    CTE->>MGR: Strategie si myslí, že má 0 akcií -> ihned pošle NOVÝ POST /order (+10 sh)!
    CLOB-->>STE: t = 450 ms: Konečně dorazí /ws/user TRADE (10 sh @ 0xABC)
    Note over STE,CTE: resolveOwner("0xABC") == null -> applyUserTradeEvent()!<br/>Fill nikdy nedorazí do CoreTradingEngine (osiřelých 18.4 % objemu v1.6.3)!
```

- **Konkrétní důkaz z CloudWatch (`btc-updown-5m-1796880300`, `10. 12. 05:25 UTC`)**: On-chain CSV ukazuje nákup **`80,0` akcií `UP` (`-52,70 USD`)**, ale CloudWatch log našeho enginu zaznamenal jen **`4` filly (`40,0` akcií = `-20,20 USD`)**! Zbylých `40,0` akcií (`-32,50 USD`) se spárovalo těsně předtím, než náš bleskový `DELETE /orders` vrátil `"CANCELLED"`, čímž engine oslepl, nevěděl o vyčerpání limitu `40` akcií, neaplikoval `overweightEdgeSkew` a dokoupil dvojnásobek do propadu (na `90` takto postižených trzích ve `v1.6.3` to prohloubilo ztrátu z `-162,73 USD` v `BT_new` na **`-298,20 USD` v Live**!).
- **Nevyzvednuté vítězné tokeny**: V trhu `btc-updown-5m-1796850900` (`09. 12. 21:15 UTC`) skončilo `10,0` vítězných `UP` akcií jako osiřelý fill při `0,0` sledovaných akciích v `CoreTradingEngine`, takže [CoreTradingEngine.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/engine/CoreTradingEngine.java#L2107-L2168) nenaplánoval `REDEEM` a na peněžence zůstalo ležet **`10,00 USD` nevyzvednutých CTF tokenů**.

### 4.3 Proč se tento bug neprojevil v backtestu? Příliš malý průnik exekuční vrstvy mezi `LIVE` a `BACKTEST`

Tvůj postřeh o příliš malém průniku kódu mezi `LIVE` a `BACKTEST` trefuje přesnou architektonickou příčinu všech tří produkčních překvapení z posledních dvou dnů (`HTTP 500 order timed out`, `HTTP 400 Already canceled` i `7 945` osiřelých akcií):

1. **Co se dělo v `BACKTEST` a `PAPER` ([SimulatedClobExecutionEngine.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/engine/SimulatedClobExecutionEngine.java#L933-L964))**:
   - Přestože `SimulatedClobExecutionEngine` správně simuloval zpoždění `/ws/user` fillu (`computeUserWsInboundDelayMs`), vystupoval **současně jako simulovaný server Polymarketu i jako klientský správce objednávek** a komunikoval s `CoreTradingEngine` napřímo přes interní `ExecutionReport`.
   - Když v simulaci dorazil `DELETE` na objednávku, která se už mezitím na serveru spárovala (ale `/ws/user` fill byl teprve na cestě), `SimulatedClobExecutionEngine` poslal do `CoreTradingEngine` přímo interní **`ExecutionReport("CANCEL_REJECTED")`** — takže `CoreTradingEngine` nechal `TrackedOrder` naživu až do příchodu fillu!
2. **Co se dělo v `LIVE` ([LiveOrderExecutionManager.java](file:///home/amuradon/dev/polymarket-bot/bot/src/main/java/cz/polymarket/bot/engine/LiveOrderExecutionManager.java#L1693-L1705) + [StrategyTradingEngine.java](file:///home/amuradon/dev/polymarket-bot/bot/src/main/java/cz/polymarket/bot/engine/StrategyTradingEngine.java#L1552-L1628))**:
   - Skutečný Polymarket CLOB při `DELETE /orders` na již spárovanou objednávku nevrací `"CANCEL_REJECTED"`, nýbrž `HTTP 200` s nejednoznačným payloadem `{"canceled": [], "not_canceled": {"0x...": "order can't be found - already canceled or matched"}}` (případně prázdným `{}`).
   - Kód `LiveOrderExecutionManager` a `/ws/user` reconciler v `StrategyTradingEngine` žil **pouze v modulu `bot`** a v `BACKTEST` se **vůbec nespouštěl**!
3. **Architektonické řešení (Maximální průnik přes Polymarket CLOB Server Stub v `common`)**:
   - Veškerou klientskou protokolovou logiku (sledování `orderId`, překryvný `DELETE`, backstop `DELETE`, rozlišení explicitního `canceled` vs. nejednoznačného `not_canceled` se stavem `AWAITING_WS_RESOLUTION`, REST fallback `GET /data/order/{id}` i `/ws/user` `MATCHED/CONFIRMED/FAILED` reconciliaci) přesuneme do **jediného sdíleného koordinátoru v `common` (`ClobClientProtocolCoordinator`)**, kterým poběží **100 % identický bytecode v `LIVE`, `PAPER` i `BACKTEST`**.
   - `SimulatedClobExecutionEngine` se stane čistým **simulátorem externího Polymarket CLOB serveru (Server Stub)**, který místo interních zkratek vrací autentické wire odpovědi Polymarketu (`POST` respuesta / `400 Already canceled` tombstone / `500 order timed out`, `DELETE` `{canceled, not_canceled}`, `GET /data/order/{id}` a asynchronní `/ws/user` `TRADE` a `CANCELLATION` události).

---

## 5. Doporučené pořadí nápravných kroků

> [!WARNING]
> **Krok 1 (sjednocení klientského exekučního protokolu `LIVE` / `PAPER` / `BACKTEST` nad Polymarket Server Stubem a odstranění osiřelých fillů) je nutný `BLOCKER` pro jakýkoli ostrý provoz**, zatímco Krok 2 (architektonická úprava samotné strategie + ověření lead signálů `H1–H5`) přinese ziskovost na úrovni `Utter-Paramecium`:

1. **Krok 1 (`BLOCKER` — Sjednocení exekučního protokolu v `common` + Polymarket Server Stub + eliminace osiřelých fillů a nevyzvednutých CTF tokenů)**:
   - Přesunout kompletní klientský CLOB životní cyklus a `/ws/user` reconciliaci do `ClobClientProtocolCoordinator` v `common`, přestavět `SimulatedClobExecutionEngine` na věrný **Polymarket CLOB Server Stub** (aby `BACKTEST` i `PAPER` testovaly na bit stejný klientský exekuční kód jako `LIVE`), zrušit nebezpečné `ClobCancelResponse.isCanceled()`, zavést stav `AWAITING_WS_RESOLUTION` s `2 000 ms` `GET /data/order/{id}` fallbackem, doplnit do `CoreTradingEngine` účtování pozdních/po-expiračních maker fillů (`recentlyClosedOrders`) a v `StrategyTradingEngine` přidat automatický sweep nevyzvednutých vítězných CTF tokenů (včetně vyzvednutí `10,00 USD` z `btc-updown-5m-1796850900`).
2. **Krok 2 (Architektonická přestavba `ParameciumMakerStrategy` podle skutečného `Utter-Paramecium`, přísně validovaná na `06. – 10. 12.` s reálnými `order_latency`, MIMO krach `03. – 05. 12.`)**:
   - **Ukotvení k `L2 Mid`**: Nikdy nedovolit `P_gauss` přetlačit reálný Polymarket `L2 Mid` (zastropovat `P_eff = min(P_gauss, L2_Mid + delta)` nebo ukotvit kotaci i obranný cancel přímo k `L2 Mid`), čímž odpadne ztrátový kbelík `-690,28 USD`.
   - **Oprava inventářového skew a spojitosti TWAP modelu**: Zrušit/Gamma-škálovat `underweightEdgeSkew` a zakázat záporný `effectiveKeepEdgeMargin` (`>= 0`); opravit `twapEffectiveLagSec = 40,0 s` (odstranění `+67%` skoku v `tau = 60 s`); povolit `0,01..0,99` a Gamma-škálovat `overweightEdgeSkew`, aby strategie mohla sbírat `01–14c` a `96–99c` křídla s vyšším limitem pozice.
   - **Struktura žebříku a vypnutí škodlivého churnu**: Vypnout `peerExodus` a `requiresAllBookMutations()` (konec `code=1013` disconnectů a zbytečného stornování `20 %` in-flight příkazů), zrušit `+1c` impulsní přískok a nahradit hustou `4×1c` zeď `1–2` řídce rozloženými stupni (pasivní BBO offset + hlubší panický bid `2–5c` pod BBO).
