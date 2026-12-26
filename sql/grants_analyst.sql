-- Read-only access to the Gold layer for an analyst group. Run once after the first prod
-- pipeline update, replacing the group as needed. Analysts get nothing on Bronze, Silver,
-- the control tables or the raw Volume.
GRANT USE CATALOG ON CATALOG workspace TO `analysts`;
GRANT USE SCHEMA ON SCHEMA workspace.rearc_data_quest TO `analysts`;
GRANT SELECT ON TABLE workspace.rearc_data_quest.gold_population_stats TO `analysts`;
GRANT SELECT ON TABLE workspace.rearc_data_quest.gold_best_year_by_series TO `analysts`;
GRANT SELECT ON TABLE workspace.rearc_data_quest.gold_series_population TO `analysts`;
