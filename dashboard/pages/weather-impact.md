---
title: Impacte Meteorològic i SLA d'Incidències
---

# Atribució de Retard Meteorològic i Latència de Detecció

```sql wx_detail
select * from rodalies.weather_impact
```

<DataTable data={wx_detail} />

```sql alerts_sla
select * from rodalies.incidents
```

<DataTable data={alerts_sla} />
