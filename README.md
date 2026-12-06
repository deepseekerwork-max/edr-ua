# edr-ua

Lookup API over Ukraine's Unified State Register (ЄДР) open data: ~2.0 million
legal entities with status, founders, beneficial owners (or the officially stated
reason for their absence) and signatories.

## Data source

Ministry of Justice of Ukraine / НАИС, published weekly as open data on
data.gov.ua — **CC BY 4.0**. Attribution is included in every API response.
This repository contains the ETL pipeline that builds the lookup database
(download → streaming XML parse → SQLite with normalized + transliterated
name indexes).

## Status

Data pipeline complete (2,021,985 records, ~5 min full rebuild). HTTP API in
development.

## Repository layout

- `etl.py` — download (HuggingFace mirror / data.gov.ua fallback) + parse + SQLite build
- `lookup.py` — CLI lookup by EDRPOU or name

## License

Code: MIT. Data: CC BY 4.0, Ministry of Justice of Ukraine / НАИС.
