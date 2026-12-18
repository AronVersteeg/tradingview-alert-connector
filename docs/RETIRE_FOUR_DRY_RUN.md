# Decentrader: Gold, Silver, IMX en SOL

**Geblokkeerd voor productie.** Aangeleverde stand 18 december 12:16 NL: WLD-USD open en 1 order.
Niet zelf opnieuw opgevraagd. Geen deployment, herstart, wijziging van account, orders of instellingen,
schijfmutatie of productie-inventaris in deze stap. Dit draaiboek en de controle zijn uitsluitend lokaal getest.
Het script kan niets verwijderen of verplaatsen. Geen app-imports, netwerk, API-sleutels of automatische start.

## Volgorde met stopmomenten

1. Controleer bij een apart goedgekeurd onderhoudsvenster de werkelijk actieve SHA tegen
   `b29d78727070f60ca2967f4e41a0a4d3edfb6c1d`. Bij afwijking opnieuw beoordelen.
   Controleer read-only rechtstreeks bij de exchange alle relevante accounts en subaccounts:
   **alle markten flat, nul orders** (inclusief stops, conditionele orders en triggers), geen lopende
   aanvraag of onbevestigd resultaat. Geen orders annuleren om dit te bereiken. Controleer de bot op
   entry-intents, herstelacties, oude plannen, webhooks en catch-up rond de uurgrens. Onzeker = stop.
2. Alleen met aparte toestemming: eerst uitsluitend de schrijversrelease
   `a3c775158335b0521a3efd96195434278601b8fb` of de kandidaat met identieke applicatiecode plus deze
   losse dry-runbestanden. Geen combinatie met andere releases. Verifieer dat er geen oude replica,
   cron, replaygenerator, webhook of andere schrijver voor deze vier meer actief is. Controleer actuele
   service-SHA, /healthz, geheugen, overige negen dashboards, 404/410 voor de vier markten en opnieuw
   flat/geen orders. Observeer minimaal een uurgrens. Bij activiteit stoppen, niet automatisch terugrollen:
   de ouder kan schrijvers weer starten. Geen wijzigingen aan de generieke order- of stoproutes.
3. Pas daarna read-only inventariseren. Controleer mount, padoverschrijvingen, eigendom en eventuele
   bindmounts afzonderlijk. Python 3.10+ moet al beschikbaar zijn; anders lokaal op een goedgekeurde
   alleen-lezen momentopname of stoppen. Niet installeren op productie. Kies een rustig moment buiten de
   candle-close; niet tegelijk met zware jobs. Geen uitvoer naar de productiedisk schrijven.
4. Controleer de uitvoer regel voor regel tegen een onafhankelijk verkregen exacte allowlist (pad,
   classificatie, exclusief gebruik, bytes en SHA-256). Zeven namen zijn niet in de aangeleverde telling
   gespecificeerd. De scanner toont aanwezige kandidaten uit de code van de ouder, geen bewijs dat
   precies die zeven bedoeld zijn. Onbekende rootbestanden vallen buiten de scan. Een gelijk aantal
   bevestigt geen eigendom. Vergelijk ook nul vreemde markten in de te beoordelen inhoud en verifieer
   een onafhankelijk herstelpunt. Geen uitrol- of wisautorisatie door een succesvolle scan.
5. Herhaal met het handmatig gecontroleerde manifestdigest. Bij elke afwijking opnieuw inventariseren,
   ook als het gedeelde uurbestand intussen normaal ververst is. Geen drempel of controle omzeilen.
   Hercontroleer alle gates, schrijvers, account en SHA vlak voor een eventuele afzonderlijk toegestane
   opschoning. Alleen expliciet goedgekeurde, individueel gevalideerde vervangbare bestanden komen dan
   in aanmerking voor omkeerbare quarantaine. Geen map-, wildcard- of substringbewerking. Geen wijziging
   van andere markten, orders, auditgegevens of persoonlijke archieven. Een definitieve wisstap is niet
   onderdeel van dit script. Controleer na een toekomstige actie hashes van beschermde bestanden op een
   consistente momentopname, dashboard, service en afwezigheid van hergroei na een uurgrens en de volgende
   reguliere start. Bij twijfel stoppen en de herstelprocedure laten beoordelen.

## Alleen lezen

Vanuit de repo, uitsluitend nadat de voorgaande controles zijn uitgevoerd:

```sh
python3 -B scripts/retire_four_dry_run.py --root /app/data
python3 -B scripts/retire_four_dry_run.py --root /app/data --expect-sha256 <gecontroleerde-manifestSha256>
```

Vervang de hoekhaken en inhoud door de gecontroleerde hash. Exit 0 = REVIEW_ONLY; elke andere exit =
geblokkeerd. Het manifest bevat padmetadata en hashes, geen posities, prijzen, tokens of bestandsinhoud.
De digest omvat ook de root en het gedeelde bestand. Deel de inventaris uitsluitend met bevoegde beheerders.

| Referentie uit shell-inventaris | Aantal | Behandeling |
|---|---:|---|
| open-liquidity-v2-gold, -silver, -imx, -sol en decentralized-dom/paxg-usd, xag-usd, imx-usd, sol-usd | 113 bestanden | Alleen exacte versies en datumbestanden. Journals audit-keep, altijd behouden. |
| Benoemde state/sidecars aan de root | 7 | state-hold: alleen hashen, geen automatische vrijgave of inhoudelijke accountcontrole. |
| binance-open-interest/imxusdt.json, xagusdt.json, xauusdt.json, solusdt.json | 4 | Alleen bij exact intern symbool en juist top-level schema; handmatig inhoud beoordelen. |
| dom-archive-paxg-xag-imx-sol-20261214.tar.gz | 1 | archive-hold: uitsluitend inhoudsopgave, niet uitpakken. Namen bewijzen geen exclusieve inhoud. Geen ander archief. |
| Totaal exclusief gedeelde file | 125 | 176430495 bytes, inclusief beschermd materiaal. Geen voorspelling van vrij te maken ruimte. |
| binance-hourly-closes.json | 1 gedeeld | shared-keep: alleen schema, doelkeys en behoudhash. Geen handmatige wijziging. |

Alleen exacte `[].symbol`-waarden XAUUSDT, XAGUSDT, IMXUSDT, SOLUSDT in de gedeelde array.
PAXGUSDT, SOLVUSDT en alle andere namen behouden. De resterende feed kan het bestand zelf verversen.
Controleer of daarbij geen niet-doeldata verloren gaan. Stop als de huidige feed meer symbolen zou
laten vervallen dan bedoeld. Audit/observatieketens, dYdX-historiek en managed orders, alle overige
backupbestanden, Git-historie, echte accountdata en eerdere exports blijven buiten de opschoning.

## Lokaal testen

`python -B test/retire_four_dry_run_test.py` maakt uitsluitend tijdelijke synthetische fixtures.
Inclusief de werkelijke CLI, referentiegrootte en telling, twee identieke scans, gewijzigde hash bij
gelijke grootte, dubbele en ontbrekende invoer, onveilige paden en intacte controlegegevens.

Afzonderlijk houden: `8b7ed7f` (private dYdX-koppeling), `f555478` (Zone-retest inclusief oudere
IMX/SOL-assets en modeldiagnose). Controleer eerst bij latere integratie op herintroductie van
geschrapte paren. Geheugen en DOGE/PEPE-beheer zijn geen onderdeel van deze opschoning.
