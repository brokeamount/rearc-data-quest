-- Read-only access to the Gold layer for an analyst group. Run once after the first prod
-- pipeline update, replacing the group as needed. Analysts get nothing on Bronze, Silver,
-- the control tables or the raw Volume.
GRANT USE CATALOG ON CATALOG workspace TO `analysts`;
GRANT USE SCHEMA ON SCHEMA workspace.productivity TO `analysts`;
GRANT SELECT ON TABLE workspace.productivity.gold_population_stats TO `analysts`;
GRANT SELECT ON TABLE workspace.productivity.gold_best_year_by_series TO `analysts`;
GRANT SELECT ON TABLE workspace.productivity.gold_series_population TO `analysts`;
