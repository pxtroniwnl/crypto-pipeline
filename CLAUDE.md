# Crypto Market Data Pipeline

Proyecto de aprendizaje de ingeniería de datos. Fase actual: 1 (extracción).

## Contexto
Pipeline ETL que extrae las top 100 criptos de CoinGecko
(/coins/markets) y guarda el JSON crudo en data/raw/ con timestamp.

## Reglas de trabajo conmigo
- Estoy aprendiendo: antes de escribir código, explícame el enfoque
  y por qué, y espera mi confirmación.
- Prefiero cambios pequeños e incrementales, un archivo a la vez.
- Después de cada pieza, hazme 1-2 preguntas para verificar que entendí.
- No uses librerías nuevas sin explicarme qué hacen y por qué esa.

## Stack
Python 3.11+, requests, tenacity, python-dotenv. Postgres llega en Fase 2.