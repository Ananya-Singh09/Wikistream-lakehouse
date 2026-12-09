-- The stream + batch join: articles with an edit spike in the last 24 hours of stream data,
-- compared with how many people usually read them (28-day average daily pageviews from batch).
--
-- signal:
--   possible_edit_war        many edits by very few people (reverting each other)
--   breaking_news_candidate  many different people editing at once
--   quiet_page_waking_up     a page almost nobody reads is suddenly being edited
--   busy_article             a busy hour on a page that's normally read

with hourly as (
    select * from {{ ref('stg_article_edits_hourly') }}
),

latest as (
    select max(hour_start) as max_hour from hourly
),

recent as (
    select h.*
    from hourly h
    cross join latest l
    where h.hour_start > l.max_hour - interval 24 hour
      and h.human_edits >= {{ var('spike_min_human_edits') }}
),

usual_views as (
    select
        p.lang,
        p.page_title,
        avg(p.views)  as avg_daily_views,
        count(*)      as days_with_views
    from {{ ref('stg_pageviews_daily') }} p
    cross join latest l
    where p.view_date >= cast(l.max_hour as date) - interval 28 day
      and p.view_date <  cast(l.max_hour as date)
    group by p.lang, p.page_title
)

select
    r.hour_start,
    r.wiki,
    r.title,
    r.edits,
    r.human_edits,
    r.editors,
    round(coalesce(v.avg_daily_views, 0), 0)                          as avg_daily_views_28d,
    coalesce(v.days_with_views, 0)                                    as days_with_views,
    round(r.human_edits * 10000.0 / nullif(v.avg_daily_views, 0), 2)  as edits_per_10k_daily_views,
    case
        when r.editors <= {{ var('edit_war_max_editors') }}          then 'possible_edit_war'
        when r.editors >= {{ var('breaking_news_min_editors') }}     then 'breaking_news_candidate'
        when coalesce(v.avg_daily_views, 0) < {{ var('low_traffic_daily_views') }} then 'quiet_page_waking_up'
        else 'busy_article'
    end as signal
from recent r
left join usual_views v
    on r.project_code = v.lang
   and r.title_key = v.page_title
order by r.human_edits desc, r.hour_start desc
