# =====================================================================================================
# CELL A - Data for the "UCL Growth vs TOD Platform" deck (run before cell B)
#
# Writes 4 small CSVs to ppt_data_growth/ (next to the ppt_data folder used by cell 13):
#   g_meta.csv     key, value                 -> ytd_2025_end, ytd_2026_end
#   g_totals.csv   yr, active_subs, ucl_viewers, ucl_minutes, tod_viewers, tod_minutes
#   g_markets.csv  yr, market, active_subs, ucl_viewers, ucl_minutes, tod_minutes   (14 markets)
#   g_monthly.csv  yr, month, tod_minutes, ucl_minutes
# Everything is D2C and excludes World Cup viewing; active subscribers exclude World-Cup-only subscribers.
# Cell B calculates every ratio, index and sentence from these counts, so nothing is typed in by hand.
#
# Before the first run, check the 3 settings marked CHECK against cell 31 (World Cup excluded analysis).
# The reconciliation printed at the end compares the totals with the V1.5 deck so you can see if they match.
# =====================================================================================================

# ---------- 0. Settings ----------
E25 <- "2025-11-28"                       # last day of YTD 2025
E26 <- "2026-11-28"                       # last day of YTD 2026 (same calendar window)

SESS_TBL  <- "ViewerSessionsSummary_SD"
SUBS_TBL  <- "DIM_SubscribersInfo_SDF"
MIN_EXPR  <- "playingtimemin"             # minutes per session (cell 4 uses playingunixtimems / 60000)

# CHECK 1: the D2C filter used in cell 31 (B2B / Indirect and B2B - Provisioned excluded)
SESS_D2C  <- "D2C_B2B = 'D2C'"            # filter on the sessions table; use "1 = 1" if D2C is set on the subscriber side only
SUBS_D2C  <- "1 = 1"                      # filter on the subscriber table, e.g. "Source_system = 'D2C'"

# CHECK 2: the World Cup rule used in cell 31 (matches, shows and draw; qualifiers, youth, women's and beach cups kept)
WC_RULE   <- "lower(coalesce(competitionName, '')) = 'fifa world cup'"

# CHECK 3: the subscriber country column and the subscription types counted as active
SUB_COUNTRY <- "Country"
SUB_TYPES   <- "('new', 'winback')"

UCL_RULE  <- "competitionName = 'UEFA Champions League' and Sports = 1 and sportname in ('Soccer', 'Football')"

if (!exists("ppt_dir")) stop("Run cell 13 first (it sets ppt_dir), or set ppt_dir to the ppt_data folder path.")
growth_dir <- file.path(dirname(ppt_dir), "ppt_data_growth")
dir.create(growth_dir, recursive = TRUE, showWarnings = FALSE)

fill   <- function(sql) {
  for (k in c("E25", "E26", "SESS_TBL", "SUBS_TBL", "MIN_EXPR", "SESS_D2C", "SUBS_D2C", "WC_RULE", "SUB_COUNTRY", "SUB_TYPES", "UCL_RULE"))
    sql <- gsub(paste0("{", k, "}"), get(k), sql, fixed = TRUE)
  sql
}
g_q    <- function(sql) sparklyr::sdf_sql(sc, fill(sql)) %>% dplyr::collect()
g_view <- function(name, sql) invisible(sparklyr::sdf_register(sparklyr::sdf_sql(sc, fill(sql)), name))

# market names: lower-case country -> deck name (add spellings here if the tables use others)
MKT_MAP <- c("egypt" = "Egypt", "saudi arabia" = "Saudi Arabia", "ksa" = "Saudi Arabia", "united arab emirates" = "UAE", "uae" = "UAE",
             "algeria" = "Algeria", "morocco" = "Morocco", "kuwait" = "Kuwait", "qatar" = "Qatar", "bahrain" = "Bahrain",
             "jordan" = "Jordan", "iraq" = "Iraq", "lebanon" = "Lebanon", "libya" = "Libya", "tunisia" = "Tunisia", "oman" = "Oman")

# ---------- 1. D2C sessions, both YTD windows, flagged UCL / World Cup ----------
g_view("g_sess", "
  select viewerID viewerId, year(to_date(startdate)) yr, month(to_date(startdate)) mth, {MIN_EXPR} mins,
         case when country is null or trim(country) in ('', 'null', 'NA') then 'unknown' else lower(trim(country)) end country,
         case when {UCL_RULE} then 1 else 0 end ucl,
         case when {WC_RULE} then 1 else 0 end wc
  from {SESS_TBL}
  where playingtimemin > 1 and instr(viewerID, '.') = 0
    and coalesce(contentcategory, '') not in ('Teaser', 'Trailers')
    and {SESS_D2C}
    and (to_date(startdate) between date'2025-01-01' and date'{E25}' or to_date(startdate) between date'2026-01-01' and date'{E26}')")

# one row per viewer and year; World Cup minutes kept apart
g_view("g_vy", "
  select viewerId, yr, sum(case when wc = 0 then mins else 0 end) nonwc_mins, sum(case when wc = 1 then mins else 0 end) wc_mins,
         sum(case when ucl = 1 and wc = 0 then mins else 0 end) ucl_mins
  from g_sess group by viewerId, yr")

# viewer market = country with the most non-World-Cup TOD minutes in the year
g_view("g_vmkt", "
  select yr, viewerId, country market from (
    select yr, viewerId, country, row_number() over (partition by yr, viewerId order by sum(mins) desc, country) rn
    from g_sess where wc = 0 group by yr, viewerId, country) t
  where rn = 1")

# ---------- 2. Active D2C subscribers (World-Cup-only subscribers removed), country of latest subscription ----------
g_view("g_subs", "
  select yr, cid, country from (
    select year(to_date(Subscription_calender_date)) yr, Customer_External_ID cid,
           lower(trim(coalesce({SUB_COUNTRY}, 'unknown'))) country,
           row_number() over (partition by year(to_date(Subscription_calender_date)), Customer_External_ID
                              order by to_date(Subscription_calender_date) desc) rn
    from {SUBS_TBL}
    where coalesce(non_commercial, 0) != 1 and coalesce(daily_weekly_flag, 0) != 1
      and Customer_External_ID is not null and trim(Customer_External_ID) not in ('', 'null')
      and lower(Subscription_type) in {SUB_TYPES} and {SUBS_D2C}
      and (to_date(Subscription_calender_date) between date'2025-01-01' and date'{E25}'
        or to_date(Subscription_calender_date) between date'2026-01-01' and date'{E26}')) t
  where rn = 1")
g_view("g_subs_x", "
  select s.* from g_subs s
  left anti join (select viewerId, yr from g_vy where nonwc_mins = 0 and wc_mins > 0) w
    on s.cid = w.viewerId and s.yr = w.yr")

# ---------- 3. Totals, markets, months ----------
v_tot <- g_q("select yr, count(case when nonwc_mins > 0 then 1 end) tod_viewers, sum(nonwc_mins) tod_minutes,
                     count(case when ucl_mins > 0 then 1 end) ucl_viewers, sum(ucl_mins) ucl_minutes
              from g_vy group by yr")
s_tot <- g_q("select yr, count(distinct cid) active_subs from g_subs_x group by yr")
g_totals <- dplyr::inner_join(s_tot, v_tot, by = "yr") %>%
  dplyr::select(yr, active_subs, ucl_viewers, ucl_minutes, tod_viewers, tod_minutes) %>% dplyr::arrange(yr)

v_mkt <- g_q("select m.yr, m.market country, count(case when v.ucl_mins > 0 then 1 end) ucl_viewers,
                     sum(v.ucl_mins) ucl_minutes, sum(v.nonwc_mins) tod_minutes
              from g_vmkt m join g_vy v on m.viewerId = v.viewerId and m.yr = v.yr group by m.yr, m.market")
s_mkt <- g_q("select yr, country, count(distinct cid) active_subs from g_subs_x group by yr, country")
g_markets <- dplyr::full_join(
    v_mkt %>% dplyr::mutate(market = unname(MKT_MAP[country])) %>% dplyr::filter(!is.na(market)) %>%
      dplyr::group_by(yr, market) %>% dplyr::summarise(dplyr::across(c(ucl_viewers, ucl_minutes, tod_minutes), sum), .groups = "drop"),
    s_mkt %>% dplyr::mutate(market = unname(MKT_MAP[country])) %>% dplyr::filter(!is.na(market)) %>%
      dplyr::group_by(yr, market) %>% dplyr::summarise(active_subs = sum(active_subs), .groups = "drop"),
    by = c("yr", "market")) %>%
  dplyr::select(yr, market, active_subs, ucl_viewers, ucl_minutes, tod_minutes) %>% dplyr::arrange(market, yr)

g_monthly <- g_q("select yr, mth month, sum(case when wc = 0 then mins else 0 end) tod_minutes,
                         sum(case when ucl = 1 and wc = 0 then mins else 0 end) ucl_minutes
                  from g_sess group by yr, mth order by yr, mth")

# ---------- 4. Sanity checks and reconciliation with the V1.5 deck ----------
miss <- setdiff(unique(MKT_MAP), unique(g_markets$market[!is.na(g_markets$active_subs) & !is.na(g_markets$ucl_viewers)]))
if (length(miss) > 0) warning("Markets missing a subscriber or viewer count: ", paste(miss, collapse = ", "),
                              " - add their spelling to MKT_MAP")
ref <- data.frame(yr = c(2025, 2026), active_subs = c(402.5e3, 561.0e3), ucl_viewers = c(260.9e3, 318.7e3),
                  ucl_hours = c(3.68e6, 4.23e6), tod_viewers = c(344.1e3, 478.6e3), tod_hours = c(19.14e6, 22.02e6))
now <- g_totals %>% dplyr::transmute(yr, active_subs, ucl_viewers, ucl_hours = ucl_minutes / 60, tod_viewers, tod_hours = tod_minutes / 60)
cat("\nReconciliation with the V1.5 deck (difference %; within +/-1% means the definitions match cell 31):\n")
print(cbind(yr = now$yr, round((now[, -1] / ref[, -1] - 1) * 100, 1)))

# ---------- 5. Write the CSVs for cell B ----------
write.csv(g_totals,  file.path(growth_dir, "g_totals.csv"),  row.names = FALSE)
write.csv(g_markets, file.path(growth_dir, "g_markets.csv"), row.names = FALSE)
write.csv(g_monthly, file.path(growth_dir, "g_monthly.csv"), row.names = FALSE)
write.csv(data.frame(key = c("ytd_2025_end", "ytd_2026_end"), value = c(E25, E26)), file.path(growth_dir, "g_meta.csv"), row.names = FALSE)
cat("\nWrote 4 files to", growth_dir, "\n")
print(g_totals)
