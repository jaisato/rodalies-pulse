---
title: Puntualitat Horària per Línia i Franja
---

# Evolució Horària de Puntualitat (`fct_line_hourly_punctuality`)

```sql hourly_trend
select
    observation_hour,
    line_id,
    punctuality_pct,
    avg_delay_minutes
from rodalies.hourly_punctuality
```

<LineChart
    data={hourly_trend}
    x=observation_hour
    y=punctuality_pct
    series=line_id
    title="Puntualitat horària (%) per línia de Rodalies"
/>
