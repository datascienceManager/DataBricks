# =====================================================================================================
# CELL 23 - Is UCL growth genuine interest, or just TOD platform growth?
# UCL vs total TOD, overall and by market, YTD 2025 vs YTD 2026 (same window as cell 21)
#
# Paste as a new cell AFTER cell 21 (it reuses q(), ex(), mk(), subd(), E25, E26 and ppt_dir from there).
# All metrics use ONE viewer table, so UCL and TOD numbers share the same filters, window and market rule:
#   sessions  : ViewerSessionsSummary_SD, playingtimemin > 1, viewer IDs without '.', 1 Jan - E25 / 1 Jan - E26
#   UCL       : competitionName = 'UEFA Champions League', Sports = 1, Soccer/Football  (same rule as cells 9 / 21)
#   market    : each viewer's country with the MOST minutes on ALL TOD content in that year
#               (one market per viewer, so UCL viewers, TOD viewers and subscribers use the same market)
#   active sub: distinct paying Customer_External_ID with a subscription record dated in the YTD window
#               (non-commercial and daily/weekly excluded). CHECK the type mix printed in step 0 - see note there.
# =====================================================================================================

MARKETS <- c("egypt", "saudi arabia", "united arab emirates", "algeria", "morocco", "kuwait", "qatar",
             "bahrain", "jordan", "iraq", "lebanon", "libya", "tunisia", "oman")
LOW_BASE <- 5000      # markets with fewer active subscribers than this in 2025 are flagged "low base"
TRACK_BAND <- 0.05    # relative growth within +/-5% of TOD = "tracking platform growth"

# ---------- 0. Diagnostic: what does the subscriber table hold? ----------
# If the only types are 'new' / 'winback', the table holds acquisition events, not the active base:
# then point ACTIVE_SUBS_SQL at the active-subscriber (daily base / entitlement) table instead.
print(q(subd("select year(to_date(Subscription_calender_date)) yr, Subscription_type, count(distinct Customer_External_ID) customers
              from DIM_SubscribersInfo_SDF
              where coalesce(non_commercial,0) != 1 and coalesce(daily_weekly_flag,0) != 1
                and (to_date(Subscription_calender_date) between date'2025-01-01' and date'{E25}'
                  or to_date(Subscription_calender_date) between date'2026-01-01' and date'{E26}')
              group by 1, 2 order by 1, 3 desc")))

ACTIVE_SUBS_SQL <- "select distinct year(to_date(Subscription_calender_date)) yr, Customer_External_ID cid
                    from DIM_SubscribersInfo_SDF
                    where coalesce(non_commercial,0) != 1 and coalesce(daily_weekly_flag,0) != 1
                      and Customer_External_ID is not null and trim(Customer_External_ID) not in ('', 'null')
                      and (to_date(Subscription_calender_date) between date'2025-01-01' and date'{E25}'
                        or to_date(Subscription_calender_date) between date'2026-01-01' and date'{E26}')"

# ---------- 1. All TOD viewing, one row per viewer x year x country ----------
mk("tod_vy", "select viewerId, yr, country, sum(mins) mins, sum(ucl * mins) ucl_mins, sum(wc * mins) wc_mins,
                     sum(case when ucl = 1 then 1 else 0 end) ucl_sessions
              from (select viewerID viewerId, year(startdate) yr, playingtimemin mins,
                           case when country is null or trim(country) in ('', 'null', 'NA') then 'unknown' else lower(trim(country)) end country,
                           case when lower(competitionName) = 'uefa champions league' and Sports = 1
                                     and sportname in ('Soccer', 'Football') then 1 else 0 end ucl,
                           case when lower(coalesce(competitionName, '')) like '%world cup%' then 1 else 0 end wc
                    from ViewerSessionsSummary_SD
                    where playingtimemin > 1 and instr(viewerID, '.') = 0
                      and (startdate between '2025-01-01' and '{E25}' or startdate between '2026-01-01' and '{E26}')) s
              group by viewerId, yr, country")

# one market per viewer per year (most minutes on all TOD content)
mk("v_mkt", "select yr, viewerId, country market from (
               select yr, viewerId, country, row_number() over (partition by yr, viewerId order by mins desc, country) rn
               from tod_vy) t where rn = 1")
mk("v_tot", "select yr, viewerId, sum(mins) mins, sum(ucl_mins) ucl_mins, sum(wc_mins) wc_mins from tod_vy group by yr, viewerId")
mk("subs_act", ACTIVE_SUBS_SQL)

# ---------- 2. Raw counts by year x market ----------
view_mkt <- q("select m.yr, m.market,
                      count(*)                                                   active_viewers,
                      sum(t.mins)                                                tod_minutes,
                      sum(case when t.mins - t.wc_mins > 0 then 1 else 0 end)    active_viewers_xwc,
                      sum(t.mins - t.wc_mins)                                    tod_minutes_xwc,
                      sum(case when t.ucl_mins > 0 then 1 else 0 end)            ucl_viewers,
                      sum(t.ucl_mins)                                            ucl_minutes
               from v_mkt m join v_tot t on m.yr = t.yr and m.viewerId = t.viewerId
               group by m.yr, m.market")
subs_mkt <- q("select s.yr, coalesce(m.market, 'no viewing (market unknown)') market, count(*) active_subs
               from subs_act s left join v_mkt m on s.yr = m.yr and s.cid = m.viewerId
               group by 1, 2")

raw <- dplyr::full_join(view_mkt, subs_mkt, by = c("yr", "market")) %>%
  dplyr::mutate(dplyr::across(-c(yr, market), ~ dplyr::coalesce(as.numeric(.x), 0)),
                Market = dplyr::case_when(market %in% MARKETS ~ tools::toTitleCase(market),
                                          market == "no viewing (market unknown)" ~ "Subscribers with no viewing",
                                          TRUE ~ "Other markets"),
                Market = ifelse(Market == "United Arab Emirates", "UAE", Market))
by_mkt <- raw %>% dplyr::group_by(yr, Market) %>% dplyr::summarise(dplyr::across(where(is.numeric), sum), .groups = "drop")
total  <- raw %>% dplyr::group_by(yr) %>% dplyr::summarise(dplyr::across(where(is.numeric), sum), .groups = "drop") %>%
  dplyr::mutate(Market = "TOD total")
base <- dplyr::bind_rows(total, by_mkt)

# Reconciliation: UCL totals here must equal the deck headline (cell 21): 504,861 / 588,459 viewers, 367,585,756 / 446,970,335 minutes
print(total %>% dplyr::select(yr, ucl_viewers, ucl_minutes, active_viewers, active_subs))

# ---------- 3. KPIs, growth, indices, classification ----------
kpi <- base %>% dplyr::mutate(
  tod_hours = tod_minutes / 60, tod_hours_xwc = tod_minutes_xwc / 60, ucl_hours = ucl_minutes / 60,
  pen_subs    = ucl_viewers / active_subs,          # UCL Viewer Penetration (of active subscribers)
  pen_viewers = ucl_viewers / active_viewers,       # UCL reach among active TOD viewers
  ucl_hrs_per_sub    = ucl_hours / active_subs,
  ucl_hrs_per_viewer = ucl_hours / ucl_viewers,
  ucl_share_tod_hrs  = ucl_hours / tod_hours)

w <- function(v) {                                   # 2025, 2026 and growth % for one KPI, one row per market
  a <- kpi %>% dplyr::filter(yr == 2025) %>% dplyr::select(Market, x25 = !!rlang::sym(v))
  b <- kpi %>% dplyr::filter(yr == 2026) %>% dplyr::select(Market, x26 = !!rlang::sym(v))
  dplyr::full_join(a, b, by = "Market") %>% dplyr::mutate(g = ifelse(x25 > 0, 100 * (x26 - x25) / x25, NA)) %>%
    dplyr::rename_with(~ paste0(v, sub("^x|^g", "_", .x)), c(x25, x26, g))
}
KPIS <- c("active_subs", "active_viewers", "tod_hours", "tod_hours_xwc", "active_viewers_xwc", "ucl_viewers", "ucl_hours",
          "pen_subs", "pen_viewers", "ucl_hrs_per_sub", "ucl_hrs_per_viewer", "ucl_share_tod_hrs")
wide <- Reduce(function(x, y) dplyr::full_join(x, y, by = "Market"), lapply(KPIS, w))
names(wide) <- sub("_$", "_growth_pct", sub("_26$", "_2026", sub("_25$", "_2025", names(wide))))

gi  <- function(u, t) ifelse(is.na(t) | abs(t) < 1e-9, NA, u / t)               # Growth Index as specified (UCL g% / TOD g%)
rgr <- function(u, t) (1 + u / 100) / (1 + t / 100)                              # relative growth ratio: robust when TOD growth is ~0 or negative
cls <- function(r) dplyr::case_when(is.na(r) ~ "n/a", r > 1 + TRACK_BAND ~ "Over-indexing",
                                    r < 1 - TRACK_BAND ~ "Under-indexing", TRUE ~ "Tracking platform growth")

idx <- wide %>% dplyr::transmute(
  Market,
  Active_subs_2025 = active_subs_2025, Active_subs_2026 = active_subs_2026,
  TOD_active_sub_growth_pct    = round(active_subs_growth_pct, 1),
  TOD_active_viewer_growth_pct = round(active_viewers_growth_pct, 1),
  TOD_hours_growth_pct         = round(tod_hours_growth_pct, 1),
  TOD_hours_exWC_growth_pct    = round(tod_hours_xwc_growth_pct, 1),
  UCL_viewer_growth_pct        = round(ucl_viewers_growth_pct, 1),
  UCL_hours_growth_pct         = round(ucl_hours_growth_pct, 1),      # = UCL minutes growth (hours = minutes / 60)
  Index_viewers_vs_subs    = round(gi(ucl_viewers_growth_pct, active_subs_growth_pct), 2),
  Index_viewers_vs_viewers = round(gi(ucl_viewers_growth_pct, active_viewers_growth_pct), 2),
  Index_hours_vs_hours     = round(gi(ucl_hours_growth_pct, tod_hours_growth_pct), 2),
  RGR_viewers_vs_subs      = round(rgr(ucl_viewers_growth_pct, active_subs_growth_pct), 3),
  RGR_hours_vs_hours       = round(rgr(ucl_hours_growth_pct, tod_hours_growth_pct), 3),
  RGR_hours_vs_hours_exWC  = round(rgr(ucl_hours_growth_pct, tod_hours_xwc_growth_pct), 3),
  Class_reach      = cls(RGR_viewers_vs_subs),          # UCL viewers vs active subscribers
  Class_engagement = cls(RGR_hours_vs_hours),           # UCL hours vs all TOD hours
  Low_base = ifelse(active_subs_2025 < LOW_BASE, "low base", ""))

per <- wide %>% dplyr::transmute(
  Market,
  Penetration_subs_2025_pct = round(100 * pen_subs_2025, 1),  Penetration_subs_2026_pct = round(100 * pen_subs_2026, 1),
  Penetration_change_pts    = round(100 * (pen_subs_2026 - pen_subs_2025), 1),
  Reach_of_viewers_2025_pct = round(100 * pen_viewers_2025, 1), Reach_of_viewers_2026_pct = round(100 * pen_viewers_2026, 1),
  UCL_hrs_per_sub_2025 = round(ucl_hrs_per_sub_2025, 2),   UCL_hrs_per_sub_2026 = round(ucl_hrs_per_sub_2026, 2),
  UCL_hrs_per_sub_growth_pct = round(ucl_hrs_per_sub_growth_pct, 1),
  UCL_hrs_per_viewer_2025 = round(ucl_hrs_per_viewer_2025, 2), UCL_hrs_per_viewer_2026 = round(ucl_hrs_per_viewer_2026, 2),
  UCL_hrs_per_viewer_growth_pct = round(ucl_hrs_per_viewer_growth_pct, 1),
  UCL_share_of_TOD_hours_2025_pct = round(100 * ucl_share_tod_hrs_2025, 1), UCL_share_of_TOD_hours_2026_pct = round(100 * ucl_share_tod_hrs_2026, 1))

# ---------- 4. What drove UCL hours growth? (exact log decomposition) ----------
# UCL hours = active subs x penetration (UCL viewers / subs) x hours per UCL viewer
dec <- wide %>% dplyr::transmute(
  Market,
  UCL_hours_growth_pct = round(ucl_hours_growth_pct, 1),
  l_tot = log(ucl_hours_2026 / ucl_hours_2025),
  l_sub = log(active_subs_2026 / active_subs_2025),
  l_pen = log(pen_subs_2026 / pen_subs_2025),
  l_eng = log(ucl_hrs_per_viewer_2026 / ucl_hrs_per_viewer_2025)) %>%
  dplyr::mutate(Share_from_subscriber_base_pct = round(100 * l_sub / l_tot, 0),
                Share_from_UCL_penetration_pct = round(100 * l_pen / l_tot, 0),
                Share_from_hours_per_viewer_pct = round(100 * l_eng / l_tot, 0),
                Main_driver = mapply(function(a, b, d) { m <- abs(c(a, b, d))
                                           if (any(!is.finite(m))) NA_character_ else c("Subscriber base", "UCL penetration", "Hours per viewer")[which.max(m)] },
                                     l_sub, l_pen, l_eng)) %>%
  dplyr::select(-dplyr::starts_with("l_"))

# ---------- 5. Monthly TOD vs UCL hours (shows the World Cup effect on the platform baseline) ----------
mon <- q(subd("select yr, mth,
                 round(sum(playingtimemin) / 60) tod_hours,
                 round(sum(case when lower(coalesce(competitionName,'')) like '%world cup%' then playingtimemin else 0 end) / 60) world_cup_hours,
                 round(sum(case when lower(competitionName) = 'uefa champions league' and Sports = 1 and sportname in ('Soccer','Football')
                                then playingtimemin else 0 end) / 60) ucl_hours
          from (select year(startdate) yr, month(startdate) mth, playingtimemin, competitionName, Sports, sportname
                from ViewerSessionsSummary_SD
                where playingtimemin > 1 and instr(viewerID, '.') = 0
                  and (startdate between '2025-01-01' and '{E25}' or startdate between '2026-01-01' and '{E26}')) s
          group by yr, mth order by yr, mth"))

df_14_1 <- kpi %>% dplyr::filter(Market == "TOD total") %>% dplyr::select(yr, active_subs, active_viewers, tod_hours, tod_hours_xwc,
                                                                          ucl_viewers, ucl_hours, pen_subs, ucl_hrs_per_sub, ucl_hrs_per_viewer, ucl_share_tod_hrs)
df_14_2 <- idx; df_14_3 <- per; df_14_4 <- dec; df_14_5 <- mon
df_14_0 <- kpi %>% dplyr::select(yr, Market, active_subs, active_viewers, active_viewers_xwc, tod_minutes, tod_minutes_xwc, ucl_viewers, ucl_minutes)

for (nm in c("df_14_0", "df_14_1", "df_14_2", "df_14_3", "df_14_4", "df_14_5"))
  write.csv(get(nm), file.path(ppt_dir, paste0(nm, "_ucl_vs_tod.csv")), row.names = FALSE)

display_many("14.0 Raw counts by market (base for every KPI)" = df_14_0,
             "14.1 TOD total vs UCL - overall" = df_14_1,
             "14.2 Growth, Growth Index and classification by market" = df_14_2,
             "14.3 Penetration and engagement per subscriber / per viewer" = df_14_3,
             "14.4 What drove UCL hours growth (log decomposition)" = df_14_4,
             "14.5 Monthly TOD vs World Cup vs UCL hours" = df_14_5)
