# Lo que aprendí procesando GTFS-RT de Rodalies en directo (sin romper el presupuesto ni perder un solo evento)

Construir un *lakehouse* de movilidad sobre un CSV limpio de Kaggle lleva una tarde. Construirlo contra los *feeds* binarios reales en producción de **Renfe Operadora (`gtfsrt.renfe.com`)**, cruzarlos con el catálogo GTFS estático de Cataluña y atribuir minutos de retraso a rachas de viento y lluvia de **AEMET OpenData** bajo un techo estricto de **≤ 35 €/mes** enseña exactamente por qué los contratos de datos y las colas *Dead-Letter Queue (DLQ)* no son opcionales.

Este artículo resume los cuatro problemas empíricos encontrados en los bytes reales de `trip_updates.pb` y `alerts.pb`, y las decisiones de arquitectura detrás de **Rodalies Pulse**.

---

## 1. Cuatro sorpresas reales dentro del binario Protobuf de Renfe

Antes de escribir la primera tabla en Apache Iceberg, capturamos *snapshots* reales de `https://gtfsrt.renfe.com/trip_updates.pb` y `https://gtfsrt.renfe.com/alerts.pb` (publicados bajo licencia abierta **CC BY 4.0**, descartando deliberadamente *endpoints* internos no documentados como `flota.json`).

Inspeccionar el cable (*wire format* Protobuf v2.0) reveló cuatro trampas que rompen un *pipeline* ingenuo en el minuto uno:

### Sorpresa 1: El espacio invisible al final de `trip_id` (`"5115J28546R2 "`)
En `trip_updates.pb`, el campo `TripDescriptor.trip_id` llega frecuentemente rellenado con un espacio ASCII `0x20` al final (`"5115J28546R2 "`), mientras que en el GTFS estático (`trips.txt`) el identificador está recortado.
- **Efecto si no lo tratas:** un `JOIN` directo en Flink SQL o dbt (`rt.trip_id = static.trip_id`) devuelve **0 filas cruzadas** sin lanzar ninguna excepción.
- **Solución:** canonicalización determinista en el borde del productor Go (`SanitizeWireString(raw, true)`) y doble guarda `TRIM(trip_id)` en Flink SQL.

### Sorpresa 2: Bytes `ISO-8859-1` / `CP1252` incrustados dentro de campos `string` de Protobuf
La especificación Protobuf exige que todo campo `string` sea UTF-8 válido. Sin embargo, `alerts.pb` inyecta avisos con tildes y caracteres catalanes/castellanos codificados directamente en Latin-1 (`p[0xFA]blico`, `estaci[0xF3]n`, `Pla[0xE7]a`).
- **Efecto si no lo tratas:** los decodificadores Protobuf estrictos fallan al deserializar el mensaje entero o corrompen los textos con `` (`U+FFFD`).
- **Solución:** decodificar a nivel de *wire tags* (`google.golang.org/protobuf/encoding/protowire`) validando `utf8.Valid(raw)` en cada *slice* y transcodificando automáticamente `CP1252`/`ISO-8859-1` a UTF-8 limpio antes de emitir al topic gobernado.

### Sorpresa 3: Adelantos codificados como `varint` de 10 bytes en complemento a dos
Cuando un tren llega 60 segundos antes de su hora programada (`delay = -60`), GTFS-RT utiliza `int32` estándar (no `sint32` *ZigZag*). En el cable aparece el entero sin signo de 64 bits `18446744073709551556` (`2^64 - 60`).
- **Efecto si no lo tratas:** un *parser* que lea `uint64` sin reconvertir a `int32` con signo interpreta 60 segundos de adelanto como un retraso absurdo o desborda tipos enteros.
- **Solución:** conversión explícita `int(int32(v))` acompañada de un contrato de rango (`min: -900`, `max: 21600` en [`contracts/trip_updates.yaml`](../../contracts/trip_updates.yaml)) que envía cualquier desviación corrupta a `rodalies.dlq.events`.

### Sorpresa 4: El *feed* es estatal y Cataluña (`Núcleo 51`) incluye `RG1`, `RT1/RT2` y `RL3/RL4`
`trip_updates.pb` mezcla en un único binario Madrid (`10...C4`), Valencia/Asturias (`30...C1`), Bilbao (`40...`) y Cataluña (`51...`). Además, dentro del `Núcleo 51` no solo existen `R1`–`R17`: conviven las redes regionales **Rodalies de Girona (`RG1`)**, **Camp de Tarragona (`RT1`, `RT2`)** y **Lleida (`RL3`, `RL4`, p. ej. `5115J33529RL4`)**.
- **Solución:** filtrado por prefijo `51` / `51T` en ingesta y expresión regular ampliada `^R(G1|L[1-4]|T[12]|1[1-7]|[1-8](N|S)?)$` verificada con tests unitarios sobre *snapshots* reales de Renfe.

---

## 2. Por qué Kafka KRaft + Flink 2.0 + Iceberg v2 + DuckDB en ≤ 35 €/mes

Operar una plataforma de datos moderna no debería requerir una factura de 600 €/mes en servicios gestionados:

1. **Kafka 4.4 en modo KRaft** elimina ZooKeeper y reduce drásticamente la huella operativa.
2. **Apache Flink 2.0** gestiona *watermarks* por tiempo de evento y deduplicación con estado (`ROW_NUMBER() OVER (PARTITION BY trip_id, stop_id, feed_timestamp ...) = 1`) en menos de `2 GB` de RAM combinada, garantizando **0 duplicados en Silver**.
3. **Apache Iceberg v2** sobre almacenamiento S3 sin coste de *egress* (**Cloudflare R2** en producción; SeaweedFS/S3 en local) nos da **Time-Travel por *snapshot*** (`/api/v1/lakehouse/snapshots?snapshot_id=...`) y compactación periódica de ficheros pequeños Parquet ZSTD.
4. **Dagster + `dbt-duckdb`** materializan la capa Gold y ejecutan **57 tests de datos y unitarios en ~1.4 segundos**, sirviendo a **FastAPI** y **Evidence.dev** con latencias de consulta inferiores a `15 ms` sin levantar un clúster Trino o ClickHouse.

Todo el nodo cabe holgadamente en un **Hetzner CPX31** (`4 vCPU`, `8 GB RAM`, `16.95 €/mes` todo incluido) expuesto únicamente mediante **Cloudflare Zero Trust Tunnel** (cero puertos HTTP/HTTPS abiertos al exterior).

---

## 3. Lección clave: sin contratos ejecutables, el *lakehouse* se convierte en un pantano

Compartir exactamente los mismos contratos YAML (`contracts/*.yaml`) entre el productor en **Go** y los validadores batch en **Python**, unido a una cola **DLQ** auditable en Bronze (`bronze.dlq_events`), permitió capturar el **100 % de tramas corruptas** sin detener jamás el *stream* en tiempo real ni contaminar las métricas públicas de puntualidad.
