# Bank Ledger Reconciliation Engine (High-Throughput PIX & TED)

Motor de **Engenharia de Dados e ConciliaÃ§Ã£o BancÃ¡ria em Escala** projetado para processar e reconciliar milhÃµes de eventos transacionais entre o **Core BancÃ¡rio** e a **CÃ¢mara de LiquidaÃ§Ã£o (BACEN/SPI)** com baixa latÃªncia, particionamento fÃ­sico de dados, *Dead Letter Queue* (DLQ) e conformidade rigorosa com a **LGPD**.

\\mermaid
flowchart LR
    A[Core Bancario PIX/TED] --> B[(Bronze Layer Particionado)]
    C[Camara Liquidacao SPI] --> B
    B --> D{Data Contract e LGPD SHA-256}
    D -->|Valido| E[(Silver Layer Particionado)]
    D -->|Invalido| F[(Quarantine DLQ)]
    E --> G[Motor Polars + SQL]
    G --> H[(Gold Layer Reconciliation Ledger)]
\
## DecisÃµes de Arquitetura (NÃ­vel ProduÃ§Ã£o BancÃ¡ria)

1. **Processamento Vetorizado com Polars (Zero Gargalo de MemÃ³ria):** SubstituiÃ§Ã£o de processamento single-thread por **Polars** (engine em Rust), permitindo validaÃ§Ã£o, hashing criptogrÃ¡fico e deduplicaÃ§Ã£o de milhÃµes de registros em segundos.
2. **Particionamento Declarativo no PostgreSQL (\PARTITION BY RANGE\):** Tabelas Bronze e Silver particionadas por \event_date\ para evitar *full table scans* e manter latÃªncia constante mesmo com crescimento histÃ³rico massivo.
3. **Quarentena & ResiliÃªncia (\quarantine.dead_letter_events\):** Eventos malformados ou com quebra de contrato (valores negativos, IDs nulos) sÃ£o isolados automaticamente com rastreabilidade de erro sem interromper a liquidaÃ§Ã£o do lote.
4. **IdempotÃªncia & Garantias ACID:** Reprocessamentos de janela operacional utilizam chaves compostas e operaÃ§Ãµes atÃ´micas \ON CONFLICT DO UPDATE\, impedindo duplicidade contÃ¡bil.
5. **GovernanÃ§a & LGPD:** AnonimizaÃ§Ã£o irreversÃ­vel de CPF/CNPJ via **SHA-256 + Salt** antes da persistÃªncia na camada Silver.


