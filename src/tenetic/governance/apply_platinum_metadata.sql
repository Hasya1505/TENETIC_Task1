-- Table & Column Comments for Agent 1: Executive
COMMENT ON TABLE workspace.tenetic_platinum.plat_executive_kpis IS
'Executive summary of monthly property rankings, total digital unique audience (in thousands), market share, and MoM/YoY growth.';
ALTER TABLE workspace.tenetic_platinum.plat_executive_kpis ALTER COLUMN unique_visitors_000s COMMENT 'Deduplicated total digital unique audience in thousands. Never sum across months.';
ALTER TABLE workspace.tenetic_platinum.plat_executive_kpis ALTER COLUMN is_latest_month COMMENT 'TRUE for the most recent reporting month. Filter is_latest_month = TRUE when user does not specify a date.';

-- Table & Column Comments for Agent 2: Product & Platform
COMMENT ON TABLE workspace.tenetic_platinum.plat_platform_performance IS
'Cross-platform audience and reach breakdown across Desktop, Mobile Web, Mobile App, and Total Digital.';
ALTER TABLE workspace.tenetic_platinum.plat_platform_performance ALTER COLUMN unique_visitors_000s COMMENT 'Unique visitors in thousands per platform. NON-ADDITIVE across platforms: never sum Desktop + Mobile Web + Mobile App; use is_total_digital = TRUE for overall totals.';
ALTER TABLE workspace.tenetic_platinum.plat_platform_performance ALTER COLUMN avg_reach_pct COMMENT 'Percentage of total digital universe reached (0-100). Always aggregate with AVG(), never SUM().';

-- Table & Column Comments for Agent 3: Regional Marketing
COMMENT ON TABLE workspace.tenetic_platinum.plat_regional_audience IS
'Country and region audience performance pre-filtered to deduplicated Total Digital users.';

-- Table & Column Comments for Agent 4: Media & Category
COMMENT ON TABLE workspace.tenetic_platinum.plat_category_benchmarks IS
'Industry category, sub-category, and parent-entity audience benchmarks across countries (pre-filtered to Total Digital).';

-- Table & Column Comments for Agent 5: Engagement & Content
COMMENT ON TABLE workspace.tenetic_platinum.plat_content_engagement IS
'Content stickiness metrics including total minutes (000s), page views (000s), visits per visitor, and minutes per visitor by platform.';
