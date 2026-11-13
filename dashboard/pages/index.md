---
title: Rodalies Pulse — Estat en Temps Real i Atribució Meteorològica
---

# Rodalies Pulse — Open Mobility Lakehouse

Analítica governada sobre feeds oficials **Renfe Rodalies GTFS-RT (CC BY 4.0)**, **TMB iTransit** i **AEMET OpenData**, processada amb **Kafka KRaft + Apache Flink 2.0 + Apache Iceberg v2 + Dagster + dbt-duckdb**.

```sql kpis
select
    count(*) as total_lines,
    round(avg(punctuality_pct), 1) as network_punctuality_pct,
    sum(severe_incidents) as active_severe_incidents,
    round(max(p95_delay_seconds) / 60.0, 1) as worst_p95_delay_min
from rodalies.line_status
```

<BigValue data={kpis} value=network_punctuality_pct title="Puntualitat Xarxa (<=3 min)" fmt="0.0'%'" />
<BigValue data={kpis} value=total_lines title="Línies Monitorades (Núcleo 51)" />
<BigValue data={kpis} value=active_severe_incidents title="Incidències Greus (>=15 min)" />
<BigValue data={kpis} value=worst_p95_delay_min title="Pitjor Retard p95 (min)" />

## Estat Operatiu per Línia

```sql lines_board
select * from rodalies.line_status
```

<DataTable data={lines_board} rows=10>
  <Column id=line_id title="Línia" />
  <Column id=operational_status title="Estat" />
  <Column id=punctuality_pct title="Puntualitat %" />
  <Column id=avg_delay_minutes title="Retard Mitjà (min)" />
  <Column id=p95_delay_seconds title="p95 Retard (s)" />
  <Column id=weather_explained_share_pct title="% Explicat per Meteo" />
  <Column id=active_alert_text title="Últim Avís" />
</DataTable>

## Correlació Meteorològica (AEMET x Rodalies)

```sql wx
select * from rodalies.weather_impact
```

<BarChart
    data={wx}
    x=line_id
    y=weather_explained_share_pct
    title="% de minuts de retard atribuïbles a pluja/vent advers (AEMET)"
/>
