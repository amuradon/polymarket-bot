# Implementační plán — Krok 2: Rekonstrukce cenotvorby, řízení inventáře a mikrostruktury žebříku `ParameciumMakerStrategy`

Po dokončení **Kroku 1** (`1f8cede`), který na `100 %` sjednotil klientský CLOB protokol mezi `LIVE`, `PAPER` a `BACKTEST` nad autentickým **Polymarket CLOB Server Stubem** (a potvrdil eliminaci osiřelých fillů při zachování realistických `ambiguousCancels = 61` a `latePostCancelFills = 29`), řeší **Krok 2** zbývající jádro problému: **proč `ParameciumMakerStrategy` v aktivním okně `v1.6.3` (`W4`) prodělala i v srovnaném backtestu `-70,79 USD` (a v Live `-367,10 USD` za `8.–10. 12.`), zatímco referenční peněženka `Utter-Paramecium` (`0x44832d0d2ec11187c1e77d786feb15f6a50254c6`) ve stejném třídenním období vydělala `+2 279,84 USD` Net.**

> [!IMPORTANT]
> **Zásada postupné ablace a ochrany proti přetrénování (Anti-Overfitting Gate):**
> Původní parametry z Iterací 1–5 byly vybrány podle celkového 11denního PnL, které bylo ze `70 %` dominováno třídenním flash-crashem `3.–5. 12.` pod syntetickou klidovou latencí `178 ms`. V **Kroku 2** proto neimplementujeme všechny změny naslepo najednou: postupujeme po izolovaných podkrocích **`2.0 → 2A → 2B → 2C → 2D`**, přičemž každý podkrok musí projít mřížkovým backtestem (parameter sweep) rozpadnutým na **4 odlišné tržní režimy** a přímým strukturálním srovnáním s `Utter-Paramecium`.

---

## 1. Přehled řešených příčin a otevřených rozhodnutí k revizi

Forenzní audit v [forensic_audit_paramecium_vs_reference.md](file:///home/amuradon/.gemini/antigravity/brain/36c88d80-d268-4a8c-8c26-984f7ea1ed2d/forensic_audit_paramecium_vs_reference.md) kvantifikoval **6 konkrétních matematických a mikrostrukturních odchylek** naší strategie od `Utter-Paramecium`:

| # | Odchylka v [ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java) | Kvantifikovaný dopad (`8.–10. 12.`) | Řešeno v podkroku |
| :--- | :--- | :--- | :--- |
| **1** | **Tenkochvostý `P_gauss` přebíjí Polymarket `L2 Mid`**: když `P_gauss > L2 Mid + 5c` (`33,5 %` objemu), žebřík sedí na `Mid - 0,66c` a `edgeLost` při poklesu BTC vůbec neruší | **`-690,28 USD`** Gross (zbytek obchodů `<= Mid + 5c` vydělal **`+391,36 USD`**!) | **Krok 2B** (+ data z **2.0**) |
| **2** | **Neškálovaný `underweightEdgeSkew = 0,030`** sráží v `15–55c` `keepEdge` do záporu (`-0,80c`) a chytá padající nože | **`-414,67 USD`** Live / **`-570,23 USD`** BT ve stavu `UNDERWEIGHT` (`FLAT` a `OVERWEIGHT` byly ziskové!) | **Krok 2C** |
| **3** | **Nespojitost rozptylu `+66,6 %` v `tau = 60,0 s`** (`twapEffectiveLagSec = 48,0 s` vs. analytických `40,0 s`) + podhodnocené `minSigma1sBps = 0,28` | Umělý skok `P_gauss` o `+4 až +7c` u umírajících `15–44c` outsiderů v poslední minutě | **Krok 2A** |
| **4** | **Odříznutí křídel `01–14c` a `96–99c`** (`[0,02; 0,98]` + neškálovaný `overweightEdgeSkew = 0,075` blokující `> 90c`) | Jen `10,6 %` našeho objemu v křídlech vs. **`42,4 %`** u `Utter-Paramecium` (`+1 334 USD` v křídlech) | **Krok 2C** |
| **5** | **Hustá `4 × 1c` zeď u BBO + `+1c` skok na 2s dead-cat bounce** místo řídké kotace a hlubokých panic bidů (`2–6c` pod BBO) | `1`-rung filly vydělaly **`+157,03 USD`**, zatímco `2–4` rung sweepy prodělaly **`-253,28 USD`** Live (`-613,90 USD` BT) | **Krok 2A** (`+1c` skok) & **Krok 2D** (geometrie) |
| **6** | **L2 `peerExodus` (`requiresAllBookMutations = true`)**: nerozliší FIFO filly cizích makerů od jejich cancelů a přetěžuje `/ws/market` (`code=1013`) | `13` odpojení `/ws/market`, `20 %` zbytečného `Already canceled` churnu, `-44,36 USD` zhoršení v aktivním okně | **Krok 2A** |

### Body k potvrzení uživatelem (User Review)

1. **Úplné odstranění `peerExodus` z produkčního kódu (`AGENTS.md` §3 Clean Code)**:
   Protože L2 agregovaný feed na Polymarketu neobsahuje příčinu úbytku hloubky (spárování cizího makera před námi ve FIFO frontě *zlepšuje* naši pozici, ale `peerExodus` jej chybně vyhodnocoval jako panický úprk a rušil naše objednávky + vynucoval `requiresAllBookMutations() == true`), navrhuji v **Kroku 2A** `peerExodus` parametry a pole ze `src/main/java` kompletně odstranit (žádný mrtvý kód na hot path) a nahradit je čistým cenovým kotvením k peer-only `L2 Mid` v **Kroku 2B**.
2. **Zařazení Kroku 2.0 (Offline ověření hypotéz informačního náskoku takerů `H1`, `H4`, `H5` + zapnutí sběru `@bookTicker` pro `H2`)**:
   Před samotnou úpravou vzorce Fair Value v **Kroku 2B** provedeme rychlou exaktní studii na historických datech (`Binance USD-M Futures aggTrades` dotažené přes existující [download_binance_futures_aggtrades.py](file:///home/amuradon/dev/polymarket-bot/scripts/download_binance_futures_aggtrades.py) pro `5.–10. 12.`, plus již uložené `5m` a `15m` Polymarket Parquet archivy), abychom věděli, zda do `Kroku 2B` kromě samotného `peer L2 Mid` rovnou zapojit i **L2 Peer Book Imbalance / `last_trade_price` microprice tilt (`H4`)** nebo **Binance Perp lead (`H1`)**. Současně navrhuji na EC2 Data Collectoru zapnout již naimplementované konfigurační přepínače `polymarket.collector.binance.spot-book-ticker-enabled=true` a `futures-book-ticker-enabled=true` v [DataCollectorService.java](file:///home/amuradon/dev/polymarket-bot/bot/src/main/java/cz/polymarket/bot/collector/DataCollectorService.java#L90-L93) pro dopředné ověření `H2` (CEX L1 `@bookTicker` microprice).

---

## 2. Architektura a postup kroků (`2.0 → 2A → 2B → 2C → 2D`)

```mermaid
flowchart TD
    S0["Krok 2.0: Offline verifikace H1 (Binance Perp), H4 (PM 5m/15m L2 OBI & Trades) a H5 (Brier kalibrace P_gauss vs L2 Mid)"]
    S2A["Krok 2A: Odstranění peerExodus & +1c impulsu, spojitost tau=60s (lag=40s) + kalibrace minSigma1sBps"]
    S2B["Krok 2B: Kotvení k peer-only L2 Mid / Microprice + Dual-Trigger Cancel (L2 pokles NEBO rychlý CEX šok od vstupu)"]
    S2C["Krok 2C: Nezáporný keepEdge floor, oprava UNDERWEIGHT skew, Gamma-škálovaný OVERWEIGHT skew + křídla 01-99c"]
    S2D["Krok 2D: Geometrie žebříku (řídké hladiny + hluboký panic bid 2-6c pod BBO) & sizing pro 2 500 USD účet"]
    REV["Nezávislý audit code-reviewer (Model: pro) + kompletní Maven testy (4 moduly) + lokální git commit"]

    S0 --> S2A --> S2B --> S2C --> S2D --> REV
```

---

## 3. Metodika více-režimové validace (povinná po každém podkroku)

Každý podkrok (`2A`, `2B`, `2C`, `2D`) bude spuštěn nad unifikovaným **Krok 1 CLOB Server Stubem** se srovnatelnou bází (`lotShares = 10`, `maxNetImbalanceShares = 40`, a ve finále `2D` škálováno pro `2 500 USD` účet) a vyhodnocen odděleně ve **4 tržních režimech**:

1. **Režim R1 — `LIVE_ORDER` Congestion (`8. 12. 15:05Z – 10. 12. 08:25Z`, `~404` aktivních 5m trhů)**:
   Primární brána — období, kde máme v Parquet telemetrii zaznamenané reálné produkční latence (`319–496 ms`) a `4s` timeouty CLOB API a kde jak Live účet, tak backtest `v1.6.3` prodělávaly. **Musí přejít do kladného čistého PnL.**
2. **Režim R2 — Post-Crash Normal/Chop (`6. 12. 00:00Z – 10. 12. 09:00Z`, `1 245` trhů)**:
   Kompletní 4,5denní období po flash-crashi — kontrola robustnosti v běžném a chopovém trhu bez extrémního směrového trendu.
3. **Režim R3 — Pre-Crash Calm (`27. 11. – 2. 12.`, `1 579` trhů)**:
   Klidný in-sample režim — ověření, že úpravy nezhorší chování v nízké volatilitě.
4. **Režim R4 — Flash-Crash Volatility (`3. 12. – 5. 12.`, `864` trhů)**:
   Sledováno odděleně, aby extrémní zisky z panických výplachů nepřekryly chování v `R1–R3`, s limitem `MaxDD <= 25 %`.

Vedle PnL, Win Rate, Sharpe a MaxDD měříme v každém kroku **4 strukturální metriky shody s `Utter-Paramecium`**:
- Hrubý edge v koši `P_gauss > L2 Mid + 5c` vs. `<= L2 Mid + 5c` (cíl: eliminace ztráty `-690 USD`),
- Čisté PnL podle stavu inventáře (`FLAT`, `OVERWEIGHT`, `UNDERWEIGHT` — cíl: eliminace ztráty `-415 USD` v `UNDERWEIGHT`),
- Rozložení objemu a Gross Edge napříč cenovými pásmy `01–14c`, `15–55c`, `56–85c`, `86–95c`, `96–99c` (cíl: kladný edge v `15–55c` a otevření křídel `01–14c` + `96–99c`),
- Podíl single-rung fillů (`1` vyplněná hladina na taker impuls — reference `Utter-Paramecium = 84,6 %`) oproti multi-rung sweepům.

---

## 4. Detailní návrh jednotlivých podkroků

### Krok 2.0: Offline verifikace hypotéz informačního náskoku takerů (`H1`, `H4`, `H5`)

**Cíl:** Zjistit exaktně z dat před úpravou kódu, jaké signály nesou reálný milisekundový předstih před nepříznivými filly v `R1` (`8.–10. 12.`), a změřit empirickou kalibraci `P_gauss` vůči `L2 Mid`.

- **Skripty a data (pouze čtení / analytický skript do `scratch/` + dotažení chybějících dnů Binance Futures)**:
  1. **`H1` (`Binance USD-M Perpetual aggTrades`)**: Spustit existující [download_binance_futures_aggtrades.py](file:///home/amuradon/dev/polymarket-bot/scripts/download_binance_futures_aggtrades.py) pro dotažení `2026-12-05 .. 2026-12-10` do `/data/polymarket/collector/binance/futures/BTCUSDT/aggTrades/` a v DuckDB změřit milisekundový předstih `Perp - Spot` v okně `[-5 000 ms, +1 000 ms]` kolem našich `1 728` ztrátových `P_gauss > Mid + 5c` fillů. *Rozhodovací pravidlo:* Do produkčního indikátoru zapojíme Binance Futures pouze tehdy, pokud i přes `100ms` dávkování `aggTrades` prokáže statisticky průkazný předstih před naším `Binance Spot + Coinbase + Kraken` feedem.
  2. **`H4` (Polymarket `5m` & `15m` L2 Orderbook Imbalance a `last_trade_price` sweepy)**: Na existujících Parquet datech `/data/polymarket/collector/polymarket/btc-updown-5m/` a `btc-updown-15m/` změřit prediktivní sílu `computePeerBookImbalance` (již existující zero-allocation metoda v [StrategyContext.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/StrategyContext.java#L190-L196)) a agresivního `last_trade_price` toku těsně před propadem `L2 Mid`.
  3. **`H5` (Empirická Brierova kalibrace `P_gauss` vs. `peer L2 Mid`)**: Sestavit kalibrační tabulku skutečné četnosti výhry `Y in {0, 1}` pro dvojice `(P_gauss, pMktUp)` na všech `3 633` trzích (`27. 11. – 10. 12.`) a odvodit optimální tvar kombinace (lineární shrinkage `w_mkt` + horní strop `maxOverMidMargin`) pro **Krok 2B**.
  4. **`H2` (Dopředný sběr CEX L1 `@bookTicker` na EC2)**: Připravit konfigurační doporučení pro zapnutí `polymarket.collector.binance.spot-book-ticker-enabled=true` a `polymarket.collector.binance.futures-book-ticker-enabled=true` na produkčním EC2 collectoru (`CPU #0`, mimo hot path strategie).

---

### Krok 2A: Hygiena modelu a eliminace škodlivého mikro-churnu (`common`)

**Dotčené soubory:**
- [ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java)
- [ParameciumMakerStrategyConfig.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyConfig.java)
- [StrategyParameterService.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/StrategyParameterService.java)
- [ParameciumMakerStrategyTest.java](file:///home/amuradon/dev/polymarket-bot/common/src/test/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyTest.java) & [ClobClientProtocolCoordinatorTest.java](file:///home/amuradon/dev/polymarket-bot/common/src/test/java/cz/polymarket/bot/engine/clob/ClobClientProtocolCoordinatorTest.java)

**Konkrétní úpravy:**
1. **Úplné odstranění L2 `peerExodus` ze strategie i konfigurace**:
   - Odstranit `peerExodusMinPeakShares`, `peerExodusDropRatio`, `peerExodusMinRemainingShares`, pole `slotPeakPeerUpShares/DownShares`, `exodusCeilingCentUp/Down` a přepis `requiresAllBookMutations()` (vrátí se na výchozí `false` z `TradingStrategy`).
   - Důsledek: Okamžitá eliminace přetížení `/ws/market` (`code=1013`), odstranění falešných self-cancelů při FIFO spárování cizích makerů před námi a výrazné zrychlení backtestu i `CPU #2` hot path.
2. **Vypnutí agresivního `+1c` BBO skoku na 2s dead-cat bounce**:
   - Umožnit hodnotu `impulseStepSigmaMult = 0.0` (výchozí `0.0` = vypnuto; v `ParameciumMakerStrategyConfig` upravit validaci tak, aby `0.0` znamenalo čistě pasivní kotaci bez skákání na `bestBid + 1c`), a otestovat ablaci `0.0` (vypnuto) vs. `{2.5, 4.0}`.
3. **Analytická spojitost rozptylu na hranici `tau = 60,0 s` a kalibrace `minSigma1sBps`**:
   - V `updateFairValueModel` ([ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java#L783-L816)) sjednotit rozptyl pro `tau >= 60 s` na `remVar = sig1s^2 * max(1.0, tauSec - twapEffectiveLagSec) + sigmaFloorTwapUsd^2` s výchozím **`twapEffectiveLagSec = 40.0`**, čímž se v bodě `tau = 60,0 s` analyticky přesně napojí na `(sig1s^2 * 60^3 / 10_800) + sigmaFloorTwapUsd^2 = 20 * sig1s^2 + sigmaFloorTwapUsd^2` s **nulovým skokem** (namísto dosavadního `+66,6%` skoku rozptylu při `48,0 s`).
   - Provést sweep `minSigma1sBps` v `{0.28, 0.50, 0.70, 0.90}` napříč `R1–R4`.

---

### Krok 2B: Kotvení Fair Value k peer-only Polymarket `L2 Mid` a Dual-Trigger Cancel (`common`)

**Dotčené soubory:**
- [ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java)
- [ParameciumMakerStrategyConfig.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyConfig.java)
- [StrategyParameterService.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/StrategyParameterService.java)
- [ParameciumMakerStrategyTest.java](file:///home/amuradon/dev/polymarket-bot/common/src/test/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyTest.java)

**Matematický návrh (Zero-Allocation na `CPU #2`):**
1. **Syntéza manipulaci-odolného peer-only tržního středu `pMktUp` na binárním CTF orderbooku**:
   - Pomocí `peerBidUp = resolvePeerBestBid(UP, lastBestBidUp)` a `peerBidDown = resolvePeerBestBid(DOWN, lastBestBidDown)` (které v `LIVE`, `PAPER` i `BACKTEST` odečítají naše vlastní odpočívající objednávky!) spočítáme implikované peer BBO pro `UP`:
     \[
     b_{\text{peer,Up}} = \max\!\bigl(\text{peerBidUp},\; 1 - \text{bestAskDown}\bigr), \qquad
     a_{\text{peer,Up}} = \min\!\bigl(\text{bestAskUp},\; 1 - \text{peerBidDown}\bigr)
     \]
   - Pokud `a_peer,Up > b_peer,Up` a spread `a_peer,Up - b_peer,Up <= maxMarketMidSpread` (např. `0.12` = `12c`, aby řídký/prázdný orderbook nezkreslil model), určíme `pMktUp = 0.5 * (b_peer,Up + a_peer,Up)` (případně doplněný o L2 peer OBI microprice člen z výsledků **Kroku 2.0** `H4`).
2. ** Shrinkage & Over-Mid Cap pro kotování (`pFairEffSide`)**:
   - Pro každou stranu `side in {UP, DOWN}` spojíme modelovou pravděpodobnost `pModelSide` s `pMktSide`:
     \[
     p_{\text{blend}} = (1 - w_{\text{mkt}})\,p_{\text{model}} + w_{\text{mkt}}\,p_{\text{mkt}}, \qquad
     p_{\text{fair,eff}} = \min\!\bigl(p_{\text{blend}},\; p_{\text{mkt}} + \Delta_{\max}\bigr)
     \]
     kde `marketMidWeight` (`w_mkt in [0.0, 1.0]`) váží tržní konsenzus Polymarketu a `maxOverMidMargin` (`Delta_max in [0.005, 0.20]`) tvrdě zakazuje tenkochvostému `P_gauss` přetlačit naši Fair Value o více než `Delta_max` nad aktuální Polymarket `L2 Mid`.
3. **Dual-Trigger Defensive Cancel (`pCancelFinalSide`) — kritická pojistka pro oba směry předstihu**:
   - Při odeslání každého slotu `s` uložíme do předalokovaných primitivních polí `double[MAX_LADDER_SLOTS]` (`0` alokací na haldě) referenční dvojici `(slotEntryModelProb[s], slotEntryEffProb[s])`.
   - Při vyhodnocení `cancelSideRiskViolations` a `reconcileExistingSideSlots` spočítáme pro každý odpočívající slot efektivní cancel pravděpodobnost jako **minimum (worst-of)** ze dvou spouštěčů:
     1. **Tržně ukotvený cancel (`pCancelMarketAnchored`)**: klesne-li Polymarket `L2 Mid` (informovaní takeři na Polymarketu pohnou knihou dříve než CEX), `pMktSide + Delta_max` okamžitě klesne pod `slotPx + keepEdge` a slot se zruší, i když `P_gauss` stále visí o `+12c` výš.
     2. **Okamžitý CEX šok od okamžiku položení slotu (`slotEntryEffProb[s] + min(0.0, pCancelModelSide - slotEntryModelProb[s])`)**: propadne-li se Binance/Coinbase spot o `-3 USD` za `50 ms` dříve, než se pohne Polymarket L2 kniha, plný pokles `pCancelModelSide - slotEntryModelProb[s]` se okamžitě odečte od ukotvené vstupní pravděpodobnosti `slotEntryEffProb[s]` — nemusíme čekat, až předchozí `+12c` polštář `P_gauss` vyprchá!
   - **Mřížkový backtest (`R1–R4`)**: 2D sweep `marketMidWeight in {0.0, 0.35, 0.60, 0.80}` × `maxOverMidMargin in {0.015, 0.025, 0.040, 0.060}`.

---

### Krok 2C: Oprava inventářového skew (`UNDERWEIGHT` / `OVERWEIGHT`), nezáporný `keepEdge` a odemčení křídel `01–14c` a `96–99c` (`common`)

**Dotčené soubory:**
- [ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java)
- [ParameciumMakerStrategyConfig.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyConfig.java)
- [ParameciumMakerStrategyTest.java](file:///home/amuradon/dev/polymarket-bot/common/src/test/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyTest.java)

**Konkrétní úpravy:**
1. **Zákaz záporného `keepEdge` a chytání padajících nožů ve stavu `UNDERWEIGHT` (`-414,67 USD` Live fix)**:
   - V `effectiveKeepEdgeMargin` ([ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java#L1780-L1782)) zavést tvrdou nezápornou podlahu `Math.max(0.0, ...)` (resp. malý kladný floor podle sweepu).
   - Vážit `underweightEdgeSkew` faktorem `(1.0 - binaryGammaFactor(pFairSide))` (v ATM/high-Gamma pásmu `15–85c` s vysokým rizikem toxického trendu se požadovaný edge nesnižuje pod základní polštář; mírná podpora párování působí jen v nízkogammových křídlech) a v `computeBboCapCent` zabránit zápornému `passiveOffsetCent` při `uSide < 0`, aby podvážená strana nikdy nepřeskakovala `peerBestBid`.
2. **Gamma-škálovaný `overweightEdgeSkew` a otevření křídel `[0.01, 0.99]` (`+1 334 USD` wing potenciál `Utter-Paramecium`)**:
   - Rozšířit výchozí `[minQuotePrice, maxQuotePrice]` z `[0.02, 0.98]` na **`[0.01, 0.99]`**.
   - Škálovat `overweightEdgeSkew` podle binární Gammy `gamma = 4 * p * (1 - p)` (např. `overweightEdgeSkew * (WING_INV_FLOOR + (1.0 - WING_INV_FLOOR) * gamma)` s `WING_INV_FLOOR ~ 0.15`): v ATM (`50c`, `gamma = 1.0`) zůstává plná ochrana proti jednostrannému naložení, zatímco na `96–99c` (`gamma = 0.15..0.04`) klesne inventářová přirážka z neprostupných `+7,5c` na `~1,1c`, což umožní přirozený sběr `96–99c` a `01–14c` likvidity stejně jako `Utter-Paramecium`.
3. **Mřížkový backtest (`R1–R4`)**: Sweep `underweightEdgeSkew in {0.000, 0.008, 0.015}`, `overweightEdgeSkew in {0.040, 0.060, 0.075}`, `baseEdgeMargin / keepEdgeMargin`, kontrola PnL ve stavech `FLAT / OVERWEIGHT / UNDERWEIGHT` a rozložení objemu do pásem `01–14c` a `96–99c`.

---

### Krok 2D: Rekonstrukce geometrie žebříku (`4 × 1c` zeď → řídká kotace + hluboký panic bid) a sizing pro `2 500 USD` účet

**Dotčené soubory:**
- [ParameciumMakerStrategyConfig.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyConfig.java) (finální kalibrované výchozí hodnoty)
- [ParameciumMakerStrategy.java](file:///home/amuradon/dev/polymarket-bot/common/src/main/java/cz/polymarket/bot/strategy/ParameciumMakerStrategy.java) (případný nelineární rozestup hlubokého panic rungu, pokud v ablaci překoná rovnoměrný `ladderStepCents`)
- [ParameciumMakerStrategyTest.java](file:///home/amuradon/dev/polymarket-bot/common/src/test/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyTest.java)

**Konkrétní úpravy a experimenty:**
1. **Geometrie hladin (`1`-rung filly vs. `2–4` rung toxické sweepy)**:
   - Otestovat mřížku `ladderLevels in {1, 2, 3}` × `ladderStepCents in {1, 2, 3, 4}` × `bboGammaOffsetCents in {1.0, 1.5, 2.0}` × `maxBidOffsetCents in {6, 10, 14}`.
   - Porovnat rovnoměrný řídký žebřík (např. `2` hladiny s krokem `3c`: pasivní BBO kotace + hluboký panic bid `-4c` pod BBO chytající kapitulaci neinformovaných prodejců s okamžitou mean-reverzí, přesně jak ukazují data `Utter-Paramecium` v tabulce `best_bid(t-1s) - fill_px` s `84,6 %` single-rung filly).
2. **Finální sizing pro ostrý účet `2 500 USD` (`MaxDD <= 25 %`)**:
   - Na kompletní sadě `27. 11. – 10. 12.` (`3 633` trhů) a odděleně na `R1` (`8.–10. 12.` `LIVE_ORDER` latence) otestovat páry `(lotShares, maxNetImbalanceShares)` pro kapitál `2 500 USD`: `(10, 40)`, `(15, 60)`, `(20, 80)`, `(25, 100)`.
   - Zvolit konfiguraci maximalizující čisté PnL v `R1` i `R2` při dodržení limitu `MaxDD <= 25 %` v `R4`.

---

## 5. Verifikační plán a kvalita kódu (`AGENTS.md` §2–§3)

1. **Čistota hot path a modulární hranice**:
   - Veškerá logika zůstává výhradně v `common` (`100%` sdílený bajtkód pro `LIVE`, `PAPER` i `BACKTEST`), `0` alokací na haldě, `0` boxování (`Double`/`Long`/`BigDecimal`) a `0` zámků v real-time smyčce na `CPU #2`, žádný `@Deprecated` či zpětně kompatibilní mrtvý kód.
2. **Deterministické syntetické testy (`0` selhání napříč všemi 4 moduly)**:
   - Nové unit testy v [ParameciumMakerStrategyTest.java](file:///home/amuradon/dev/polymarket-bot/common/src/test/java/cz/polymarket/bot/strategy/ParameciumMakerStrategyTest.java) pokrývající:
     - analytickou spojitost `updateFairValueModel` v `tau = 60,01 s` vs. `59,99 s` (`|Delta P| < 1e-4`),
     - kotvení `pFairEff` k peer-only `L2 Mid` když `P_gauss` ustřelí o `+15c` nad trh,
     - oba směry **Dual-Trigger Cancel** (okamžitý cancel při poklesu `L2 Mid` při stojícím CEXu i okamžitý cancel při `-3,5 USD` CEX šoku při stojícím `L2 Mid` z dříve přestřeleného `P_gauss`),
     - nezáporný `keepEdge` ve stavu `UNDERWEIGHT` a odemčení kotací na `0,01` / `0,99` při `OVERWEIGHT`,
     - identické chování `LIVE` vs. `PAPER` / `BACKTEST` při odečtu vlastních objednávek z `peerBestBid`.
   - Spuštění `mvn test` napříč `common`, `connector`, `bot`, `backtest` (`0` selhání).
3. **Nezávislý audit a lokální commit**:
   - Aktualizace vyhodnocovacího artefaktu s tabulkami ablace `2.0 → 2D` ve všech 4 režimech `R1–R4` oproti `Utter-Paramecium`.
   - Povinný audit subagentem `code-reviewer` (`Model: "pro"`) až do `VERDICT: APPROVED`, následovaný lokálním `git commit` (bez `git push`).
