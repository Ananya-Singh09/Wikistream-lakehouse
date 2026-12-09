-- Top 100 most-read articles per language per day.
select
    view_date,
    lang,
    page_title,
    replace(page_title, '_', ' ') as title,
    views,
    desktop_views,
    mobile_views,
    rank() over (partition by view_date, lang order by views desc) as daily_rank
from {{ ref('stg_pageviews_daily') }}
-- Special pages (Main_Page, Special:Search, ...) dominate raw counts but aren't articles.
where page_title not in ('Main_Page', '-')
  and page_title not like 'Special:%'
qualify daily_rank <= 100
