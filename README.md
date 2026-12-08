# Bank Ledger Reconciliation Engine (High-Throughput PIX & TED)

Motor de **Engenharia de Dados e Conciliação Bancária em Escala** projetado para processar e reconciliar milhões de eventos transacionais entre o **Core Bancário** e a **Câmara de Liquidação (BACEN/SPI)** com baixa latência, particionamento físico de dados, *Dead Letter Queue* (DLQ) e conformidade rigorosa com a **LGPD**.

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
## Decisões de Arquitetura (Nível Produção Bancária)

1. **Processamento Vetorizado com Polars (Zero Gargalo de Memória):** Substituição de processamento single-thread por **Polars** (engine em Rust), permitindo validação, hashing criptográfico e deduplicação de milhões de registros em segundos.
2. **Particionamento Declarativo no PostgreSQL (\PARTITION BY RANGE\):** Tabelas Bronze e Silver particionadas por \event_date\ para evitar *full table scans* e manter latência constante mesmo com crescimento histórico massivo.
3. **Quarentena & Resiliência (\quarantine.dead_letter_events\):** Eventos malformados ou com quebra de contrato (valores negativos, IDs nulos) são isolados automaticamente com rastreabilidade de erro sem interromper a liquidação do lote.
4. **Idempotência & Garantias ACID:** Reprocessamentos de janela operacional utilizam chaves compostas e operações atômicas \ON CONFLICT DO UPDATE\, impedindo duplicidade contábil.
5. **Governança & LGPD:** Anonimização irreversível de CPF/CNPJ via **SHA-256 + Salt** antes da persistência na camada Silver.
