-- Combine Aggregated Outputs
-- Order By ['metric_time__day', 'gross_revenue', 'user__region'] Limit 20
-- Write to DataTable
WITH sma_10001_cte AS (
  -- Read Elements From Semantic Model 'order_detail'
  -- Metric Time Dimension 'ordered_on'
  SELECT
    DATE_TRUNC('day', ordered_at) AS metric_time__day
    , user_id AS user
    , 1 AS __calendar_order_lines
    , line_amount AS __gross_revenue
    , 1 AS __order_lines
    , quantity AS __units_sold
  FROM rendered_query_1.order_detail order_detail_src_10000
)

, sma_10002_cte AS (
  -- Read Elements From Semantic Model 'user'
  -- Metric Time Dimension 'registered_on'
  SELECT
    DATE_TRUNC('day', created_at) AS metric_time__day
    , user_id AS user
    , region
    , is_vip AS vip_flag
    , region AS user__region
    , is_vip AS user__vip_flag
    , 1 AS __user_signups
  FROM rendered_query_1.user user_src_10000
)

, cm_0_cte AS (
  -- Constrain Output with WHERE
  -- Select: ['__order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']
  -- Aggregate Inputs for Simple Metrics
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , SUM(order_lines) AS order_lines
  FROM (
    -- Join Standard Outputs
    -- Select: ['__order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']
    SELECT
      subq_8.metric_time__day AS metric_time__day
      , sma_10002_cte.region AS user__region
      , sma_10002_cte.vip_flag AS user__vip_flag
      , subq_8.__order_lines AS order_lines
    FROM (
      -- Read From CTE For node_id=sma_10001
      -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]
      SELECT
        metric_time__day
        , sma_10001_cte.user
        , __order_lines
      FROM sma_10001_cte
      WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'
    ) subq_8
    LEFT OUTER JOIN
      sma_10002_cte
    ON
      subq_8.user = sma_10002_cte.user
  ) subq_13
  WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)
  GROUP BY
    metric_time__day
    , user__region
    , user__vip_flag
)

, cm_1_cte AS (
  -- Constrain Output with WHERE
  -- Select: ['__user_signups', 'user__region', 'user__vip_flag', 'metric_time__day']
  -- Aggregate Inputs for Simple Metrics
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , SUM(user_signups) AS user_signups
  FROM (
    -- Read From CTE For node_id=sma_10002
    -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]
    -- Select: ['__user_signups', 'user__region', 'user__vip_flag', 'metric_time__day']
    SELECT
      metric_time__day
      , user__region
      , user__vip_flag
      , __user_signups AS user_signups
    FROM sma_10002_cte
    WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'
  ) subq_20
  WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)
  GROUP BY
    metric_time__day
    , user__region
    , user__vip_flag
)

, cm_2_cte AS (
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , CAST(order_lines AS DOUBLE PRECISION) / CAST(NULLIF(user_signups, 0) AS DOUBLE PRECISION) AS orders_per_signup
  FROM (
    -- Combine Aggregated Outputs
    SELECT
      COALESCE(cm_0_cte.metric_time__day, cm_1_cte.metric_time__day) AS metric_time__day
      , COALESCE(cm_0_cte.user__region, cm_1_cte.user__region) AS user__region
      , COALESCE(cm_0_cte.user__vip_flag, cm_1_cte.user__vip_flag) AS user__vip_flag
      , MAX(cm_0_cte.order_lines) AS order_lines
      , MAX(cm_1_cte.user_signups) AS user_signups
    FROM cm_0_cte
    FULL OUTER JOIN
      cm_1_cte
    ON
      (
        cm_0_cte.user__region = cm_1_cte.user__region
      ) AND (
        cm_0_cte.user__vip_flag = cm_1_cte.user__vip_flag
      ) AND (
        cm_0_cte.metric_time__day = cm_1_cte.metric_time__day
      )
    GROUP BY
      COALESCE(cm_0_cte.metric_time__day, cm_1_cte.metric_time__day)
      , COALESCE(cm_0_cte.user__region, cm_1_cte.user__region)
      , COALESCE(cm_0_cte.user__vip_flag, cm_1_cte.user__vip_flag)
  ) subq_25
)

SELECT
  COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_48.user__region, subq_49.user__region, subq_50.user__region, subq_68.user__region) AS user__region
  , COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_48.metric_time__day, subq_49.metric_time__day, subq_50.metric_time__day, subq_68.metric_time__day) AS metric_time__day
  , COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_48.user__vip_flag, subq_49.user__vip_flag, subq_50.user__vip_flag, subq_68.user__vip_flag) AS user__vip_flag
  , MAX(subq_27.signup_index) AS signup_index
  , MAX(subq_28.orders_per_signup) AS orders_per_signup
  , MAX(subq_38.gross_revenue) AS gross_revenue
  , MAX(subq_48.units_sold) AS units_sold
  , MAX(subq_49.order_lines) AS order_lines
  , MAX(subq_50.user_signups) AS user_signups
  , COALESCE(MAX(subq_68.calendar_order_lines), 0) AS calendar_order_lines
FROM (
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , orders_per_signup * 100 AS signup_index
  FROM (
    -- Read From CTE For node_id=cm_2
    SELECT
      metric_time__day
      , user__region
      , user__vip_flag
      , orders_per_signup
    FROM cm_2_cte
  ) subq_26
) subq_27
FULL OUTER JOIN (
  -- Read From CTE For node_id=cm_2
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , orders_per_signup
  FROM cm_2_cte
) subq_28
ON
  (
    subq_27.user__region = subq_28.user__region
  ) AND (
    subq_27.user__vip_flag = subq_28.user__vip_flag
  ) AND (
    subq_27.metric_time__day = subq_28.metric_time__day
  )
FULL OUTER JOIN (
  -- Constrain Output with WHERE
  -- Select: ['__gross_revenue', 'user__region', 'user__vip_flag', 'metric_time__day']
  -- Aggregate Inputs for Simple Metrics
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , SUM(gross_revenue) AS gross_revenue
  FROM (
    -- Join Standard Outputs
    -- Select: ['__gross_revenue', 'user__region', 'user__vip_flag', 'metric_time__day']
    SELECT
      subq_30.metric_time__day AS metric_time__day
      , sma_10002_cte.region AS user__region
      , sma_10002_cte.vip_flag AS user__vip_flag
      , subq_30.__gross_revenue AS gross_revenue
    FROM (
      -- Read From CTE For node_id=sma_10001
      -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]
      SELECT
        metric_time__day
        , sma_10001_cte.user
        , __gross_revenue
      FROM sma_10001_cte
      WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'
    ) subq_30
    LEFT OUTER JOIN
      sma_10002_cte
    ON
      subq_30.user = sma_10002_cte.user
  ) subq_34
  WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)
  GROUP BY
    metric_time__day
    , user__region
    , user__vip_flag
) subq_38
ON
  (
    COALESCE(subq_27.user__region, subq_28.user__region) = subq_38.user__region
  ) AND (
    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag) = subq_38.user__vip_flag
  ) AND (
    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day) = subq_38.metric_time__day
  )
FULL OUTER JOIN (
  -- Constrain Output with WHERE
  -- Select: ['__units_sold', 'user__region', 'user__vip_flag', 'metric_time__day']
  -- Aggregate Inputs for Simple Metrics
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , SUM(units_sold) AS units_sold
  FROM (
    -- Join Standard Outputs
    -- Select: ['__units_sold', 'user__region', 'user__vip_flag', 'metric_time__day']
    SELECT
      subq_40.metric_time__day AS metric_time__day
      , sma_10002_cte.region AS user__region
      , sma_10002_cte.vip_flag AS user__vip_flag
      , subq_40.__units_sold AS units_sold
    FROM (
      -- Read From CTE For node_id=sma_10001
      -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]
      SELECT
        metric_time__day
        , sma_10001_cte.user
        , __units_sold
      FROM sma_10001_cte
      WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'
    ) subq_40
    LEFT OUTER JOIN
      sma_10002_cte
    ON
      subq_40.user = sma_10002_cte.user
  ) subq_44
  WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)
  GROUP BY
    metric_time__day
    , user__region
    , user__vip_flag
) subq_48
ON
  (
    COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region) = subq_48.user__region
  ) AND (
    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag) = subq_48.user__vip_flag
  ) AND (
    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day) = subq_48.metric_time__day
  )
FULL OUTER JOIN (
  -- Read From CTE For node_id=cm_0
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , order_lines
  FROM cm_0_cte
) subq_49
ON
  (
    COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_48.user__region) = subq_49.user__region
  ) AND (
    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_48.user__vip_flag) = subq_49.user__vip_flag
  ) AND (
    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_48.metric_time__day) = subq_49.metric_time__day
  )
FULL OUTER JOIN (
  -- Read From CTE For node_id=cm_1
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , user_signups
  FROM cm_1_cte
) subq_50
ON
  (
    COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_48.user__region, subq_49.user__region) = subq_50.user__region
  ) AND (
    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_48.user__vip_flag, subq_49.user__vip_flag) = subq_50.user__vip_flag
  ) AND (
    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_48.metric_time__day, subq_49.metric_time__day) = subq_50.metric_time__day
  )
FULL OUTER JOIN (
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , user__region
    , user__vip_flag
    , COALESCE(__calendar_order_lines, 0) AS calendar_order_lines
  FROM (
    -- Constrain Output with WHERE
    SELECT
      calendar_order_lines AS __calendar_order_lines
      , user__region
      , user__vip_flag
      , metric_time__day
    FROM (
      -- Join to Time Spine Dataset
      -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]
      SELECT
        subq_64.metric_time__day AS metric_time__day
        , subq_59.user__region AS user__region
        , subq_59.user__vip_flag AS user__vip_flag
        , subq_59.__calendar_order_lines AS calendar_order_lines
      FROM (
        -- Read From Time Spine 'mf_time_spine'
        -- Change Column Aliases
        -- Select: ['metric_time__day']
        -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]
        -- Select: ['metric_time__day']
        SELECT
          ds AS metric_time__day
        FROM rendered_query_1.mf_time_spine time_spine_src_10000
        WHERE ds BETWEEN '2024-01-01' AND '2024-01-07'
      ) subq_64
      LEFT OUTER JOIN (
        -- Constrain Output with WHERE
        -- Select: ['__calendar_order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']
        -- Aggregate Inputs for Simple Metrics
        SELECT
          metric_time__day
          , user__region
          , user__vip_flag
          , SUM(calendar_order_lines) AS __calendar_order_lines
        FROM (
          -- Join Standard Outputs
          -- Select: ['__calendar_order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']
          SELECT
            subq_52.metric_time__day AS metric_time__day
            , sma_10002_cte.region AS user__region
            , sma_10002_cte.vip_flag AS user__vip_flag
            , subq_52.__calendar_order_lines AS calendar_order_lines
          FROM (
            -- Read From CTE For node_id=sma_10001
            -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]
            SELECT
              metric_time__day
              , sma_10001_cte.user
              , __calendar_order_lines
            FROM sma_10001_cte
            WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'
          ) subq_52
          LEFT OUTER JOIN
            sma_10002_cte
          ON
            subq_52.user = sma_10002_cte.user
        ) subq_56
        WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)
        GROUP BY
          metric_time__day
          , user__region
          , user__vip_flag
      ) subq_59
      ON
        subq_64.metric_time__day = subq_59.metric_time__day
      WHERE subq_64.metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'
    ) subq_66
    WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)
  ) subq_67
) subq_68
ON
  (
    COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_48.user__region, subq_49.user__region, subq_50.user__region) = subq_68.user__region
  ) AND (
    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_48.user__vip_flag, subq_49.user__vip_flag, subq_50.user__vip_flag) = subq_68.user__vip_flag
  ) AND (
    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_48.metric_time__day, subq_49.metric_time__day, subq_50.metric_time__day) = subq_68.metric_time__day
  )
GROUP BY
  COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_48.metric_time__day, subq_49.metric_time__day, subq_50.metric_time__day, subq_68.metric_time__day)
  , COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_48.user__region, subq_49.user__region, subq_50.user__region, subq_68.user__region)
  , COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_48.user__vip_flag, subq_49.user__vip_flag, subq_50.user__vip_flag, subq_68.user__vip_flag)
ORDER BY metric_time__day, gross_revenue DESC, user__region
LIMIT 20
