# Power BI dashboard

dbt writes the marts as Parquet files to `exports/`. Power BI Desktop (free, Windows) reads
them directly.

## Connect

1. Run `dbt build` (or let the Airflow DAG do it) so `exports/*.parquet` exist.
2. Power BI Desktop → **Get data → Parquet** → pick `exports/mart_edit_spikes.parquet`.
   Repeat for `fct_wiki_activity_hourly.parquet` and `mart_top_articles_daily.parquet`.
   (From WSL the folder is at `\\wsl$\Ubuntu\home\<you>\wikistream-lakehouse\exports`.)
3. Save as `powerbi/wikistream.pbix` and commit it.

## Pages

**1. Live activity**
- Line chart: `fct_wiki_activity_hourly[hour_start]` × `edits`, legend = `wiki` (filter to top 5 wikis)
- Card: total edits last 24 h; card: bot share
- Bar: edits by wiki, last 24 h

**2. Edit spikes (the stream + batch join)**
- Table: `title`, `hour_start`, `human_edits`, `editors`, `avg_daily_views_28d`, `signal`
- Conditional formatting on `signal` (edit war = red, breaking news = orange)
- Scatter: x = `avg_daily_views_28d` (log scale), y = `human_edits`, legend = `signal`.
  Edit wars sit high with few editors; quiet pages waking up sit far left.

**3. What India and the world read**
- Bar: top 20 from `mart_top_articles_daily` for the latest `view_date`
- Slicer: `view_date`

## DAX measures

```DAX
Edits (24h) =
CALCULATE (
    SUM ( fct_wiki_activity_hourly[edits] ),
    fct_wiki_activity_hourly[hour_start] >= MAX ( fct_wiki_activity_hourly[hour_start] ) - 1
)

Bot share =
DIVIDE ( SUM ( fct_wiki_activity_hourly[bot_events] ), SUM ( fct_wiki_activity_hourly[events] ) )

Possible edit wars =
CALCULATE ( COUNTROWS ( mart_edit_spikes ), mart_edit_spikes[signal] = "possible_edit_war" )
```

Take a screenshot of each page for `docs/img/` and the README.
