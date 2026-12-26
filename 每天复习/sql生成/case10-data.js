window.CASE10 = {
  "pops": [
    {
      "metric": "signup_index",
      "pending": [
        "orders_per_signup",
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": []
    },
    {
      "metric": "orders_per_signup",
      "pending": [
        "signup_index",
        "orders_per_signup",
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": []
    },
    {
      "metric": "order_lines",
      "pending": [
        "user_signups",
        "orders_per_signup",
        "signup_index",
        "orders_per_signup",
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": []
    },
    {
      "metric": "user_signups",
      "pending": [
        "orders_per_signup",
        "signup_index",
        "orders_per_signup",
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": [
        "smp_0"
      ]
    },
    {
      "metric": "orders_per_signup",
      "pending": [
        "signup_index",
        "orders_per_signup",
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": [
        "smp_0",
        "smp_1"
      ]
    },
    {
      "metric": "signup_index",
      "pending": [
        "orders_per_signup",
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": [
        "smp_0",
        "smp_1",
        "drv_0"
      ]
    },
    {
      "metric": "orders_per_signup",
      "pending": [
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": [
        "smp_0",
        "smp_1",
        "drv_0",
        "drv_1"
      ]
    },
    {
      "metric": "gross_revenue",
      "pending": [
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": [
        "smp_0",
        "smp_1",
        "drv_0",
        "drv_1"
      ]
    },
    {
      "metric": "units_sold",
      "pending": [
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "built": [
        "smp_0",
        "smp_1",
        "drv_0",
        "drv_1",
        "smp_2"
      ]
    },
    {
      "metric": "order_lines",
      "pending": [
        "user_signups",
        "calendar_order_lines"
      ],
      "built": [
        "smp_0",
        "smp_1",
        "drv_0",
        "drv_1",
        "smp_2",
        "smp_3"
      ]
    },
    {
      "metric": "user_signups",
      "pending": [
        "calendar_order_lines"
      ],
      "built": [
        "smp_0",
        "smp_1",
        "drv_0",
        "drv_1",
        "smp_2",
        "smp_3"
      ]
    },
    {
      "metric": "calendar_order_lines",
      "pending": [],
      "built": [
        "smp_0",
        "smp_1",
        "drv_0",
        "drv_1",
        "smp_2",
        "smp_3"
      ]
    }
  ],
  "nodes": {
    "smp_0": {
      "type": "SimpleMetricsQueryNode",
      "metrics": [
        "order_lines"
      ],
      "deps": [],
      "out": "cm_0"
    },
    "smp_1": {
      "type": "SimpleMetricsQueryNode",
      "metrics": [
        "user_signups"
      ],
      "deps": [],
      "out": "cm_1"
    },
    "drv_0": {
      "type": "DerivedMetricsQueryNode",
      "metrics": [
        "orders_per_signup"
      ],
      "deps": [
        "smp_0",
        "smp_1"
      ],
      "out": "cm_2"
    },
    "drv_1": {
      "type": "DerivedMetricsQueryNode",
      "metrics": [
        "signup_index"
      ],
      "deps": [
        "drv_0"
      ],
      "out": "cm_3"
    },
    "smp_2": {
      "type": "SimpleMetricsQueryNode",
      "metrics": [
        "gross_revenue"
      ],
      "deps": [],
      "out": "cm_4"
    },
    "smp_3": {
      "type": "SimpleMetricsQueryNode",
      "metrics": [
        "units_sold"
      ],
      "deps": [],
      "out": "cm_5"
    },
    "smp_4": {
      "type": "SimpleMetricsQueryNode",
      "metrics": [
        "calendar_order_lines"
      ],
      "deps": [],
      "out": "cm_6"
    },
    "tpl_0": {
      "type": "TopLevelQueryNode",
      "metrics": [
        "signup_index",
        "orders_per_signup",
        "gross_revenue",
        "units_sold",
        "order_lines",
        "user_signups",
        "calendar_order_lines"
      ],
      "deps": [
        "drv_1",
        "drv_0",
        "smp_2",
        "smp_3",
        "smp_0",
        "smp_1",
        "smp_4"
      ],
      "out": "cao_1"
    }
  },
  "steps": [
    {
      "path": [
        "tpl_0",
        "drv_1",
        "drv_0",
        "smp_0"
      ],
      "skip": false,
      "visit": "visit_simple_metrics_query_node",
      "inputs": []
    },
    {
      "path": [
        "tpl_0",
        "drv_1",
        "drv_0",
        "smp_1"
      ],
      "skip": false,
      "visit": "visit_simple_metrics_query_node",
      "inputs": []
    },
    {
      "path": [
        "tpl_0",
        "drv_1",
        "drv_0"
      ],
      "skip": false,
      "visit": "visit_derived_metrics_query_node",
      "inputs": [
        "cm_0",
        "cm_1"
      ]
    },
    {
      "path": [
        "tpl_0",
        "drv_1"
      ],
      "skip": false,
      "visit": "visit_derived_metrics_query_node",
      "inputs": [
        "cm_2"
      ]
    },
    {
      "path": [
        "tpl_0",
        "drv_0",
        "smp_0"
      ],
      "skip": true
    },
    {
      "path": [
        "tpl_0",
        "drv_0",
        "smp_1"
      ],
      "skip": true
    },
    {
      "path": [
        "tpl_0",
        "drv_0"
      ],
      "skip": true
    },
    {
      "path": [
        "tpl_0",
        "smp_2"
      ],
      "skip": false,
      "visit": "visit_simple_metrics_query_node",
      "inputs": []
    },
    {
      "path": [
        "tpl_0",
        "smp_3"
      ],
      "skip": false,
      "visit": "visit_simple_metrics_query_node",
      "inputs": []
    },
    {
      "path": [
        "tpl_0",
        "smp_0"
      ],
      "skip": true
    },
    {
      "path": [
        "tpl_0",
        "smp_1"
      ],
      "skip": true
    },
    {
      "path": [
        "tpl_0",
        "smp_4"
      ],
      "skip": false,
      "visit": "visit_simple_metrics_query_node",
      "inputs": []
    },
    {
      "path": [
        "tpl_0"
      ],
      "skip": false,
      "visit": "visit_top_level_query_node",
      "inputs": [
        "cm_3",
        "cm_2",
        "cm_4",
        "cm_5",
        "cm_0",
        "cm_1",
        "cm_6"
      ]
    }
  ],
  "before": {
    "wrd_0": {
      "type": "WriteToResultDataTableNode",
      "parents": [
        "obl_0"
      ],
      "metrics": []
    },
    "obl_0": {
      "type": "OrderByLimitNode",
      "parents": [
        "cao_1"
      ],
      "metrics": []
    },
    "cao_1": {
      "type": "CombineAggregatedOutputsNode",
      "parents": [
        "cm_3",
        "cm_2",
        "cm_4",
        "cm_5",
        "cm_0",
        "cm_1",
        "cm_6"
      ],
      "metrics": []
    },
    "cm_3": {
      "type": "ComputeMetricsNode",
      "parents": [
        "cm_2"
      ],
      "metrics": [
        "signup_index"
      ]
    },
    "cm_2": {
      "type": "ComputeMetricsNode",
      "parents": [
        "cao_0"
      ],
      "metrics": [
        "orders_per_signup"
      ]
    },
    "cao_0": {
      "type": "CombineAggregatedOutputsNode",
      "parents": [
        "cm_0",
        "cm_1"
      ],
      "metrics": []
    },
    "cm_0": {
      "type": "ComputeMetricsNode",
      "parents": [
        "am_0"
      ],
      "metrics": [
        "order_lines"
      ]
    },
    "am_0": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_2"
      ],
      "metrics": []
    },
    "pfe_2": {
      "type": "SelectorNode",
      "parents": [
        "wcc_0"
      ],
      "metrics": []
    },
    "wcc_0": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_1"
      ],
      "metrics": []
    },
    "pfe_1": {
      "type": "SelectorNode",
      "parents": [
        "jso_0"
      ],
      "metrics": []
    },
    "jso_0": {
      "type": "JoinOnEntitiesNode",
      "parents": [
        "ctr_0",
        "pfe_0"
      ],
      "metrics": []
    },
    "ctr_0": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10001"
      ],
      "metrics": []
    },
    "sma_10001": {
      "type": "MetricTimeDimensionTransformNode",
      "parents": [
        "rss_10001"
      ],
      "metrics": []
    },
    "rss_10001": {
      "type": "ReadSqlSourceNode",
      "parents": [],
      "metrics": []
    },
    "pfe_0": {
      "type": "SelectorNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "sma_10002": {
      "type": "MetricTimeDimensionTransformNode",
      "parents": [
        "rss_10004"
      ],
      "metrics": []
    },
    "rss_10004": {
      "type": "ReadSqlSourceNode",
      "parents": [],
      "metrics": []
    },
    "cm_1": {
      "type": "ComputeMetricsNode",
      "parents": [
        "am_1"
      ],
      "metrics": [
        "user_signups"
      ]
    },
    "am_1": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_4"
      ],
      "metrics": []
    },
    "pfe_4": {
      "type": "SelectorNode",
      "parents": [
        "wcc_1"
      ],
      "metrics": []
    },
    "wcc_1": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_3"
      ],
      "metrics": []
    },
    "pfe_3": {
      "type": "SelectorNode",
      "parents": [
        "ctr_1"
      ],
      "metrics": []
    },
    "ctr_1": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "cm_4": {
      "type": "ComputeMetricsNode",
      "parents": [
        "am_2"
      ],
      "metrics": [
        "gross_revenue"
      ]
    },
    "am_2": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_7"
      ],
      "metrics": []
    },
    "pfe_7": {
      "type": "SelectorNode",
      "parents": [
        "wcc_2"
      ],
      "metrics": []
    },
    "wcc_2": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_6"
      ],
      "metrics": []
    },
    "pfe_6": {
      "type": "SelectorNode",
      "parents": [
        "jso_1"
      ],
      "metrics": []
    },
    "jso_1": {
      "type": "JoinOnEntitiesNode",
      "parents": [
        "ctr_2",
        "pfe_5"
      ],
      "metrics": []
    },
    "ctr_2": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10001"
      ],
      "metrics": []
    },
    "pfe_5": {
      "type": "SelectorNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "cm_5": {
      "type": "ComputeMetricsNode",
      "parents": [
        "am_3"
      ],
      "metrics": [
        "units_sold"
      ]
    },
    "am_3": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_10"
      ],
      "metrics": []
    },
    "pfe_10": {
      "type": "SelectorNode",
      "parents": [
        "wcc_3"
      ],
      "metrics": []
    },
    "wcc_3": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_9"
      ],
      "metrics": []
    },
    "pfe_9": {
      "type": "SelectorNode",
      "parents": [
        "jso_2"
      ],
      "metrics": []
    },
    "jso_2": {
      "type": "JoinOnEntitiesNode",
      "parents": [
        "ctr_3",
        "pfe_8"
      ],
      "metrics": []
    },
    "ctr_3": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10001"
      ],
      "metrics": []
    },
    "pfe_8": {
      "type": "SelectorNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "cm_6": {
      "type": "ComputeMetricsNode",
      "parents": [
        "wcc_5"
      ],
      "metrics": [
        "calendar_order_lines"
      ]
    },
    "wcc_5": {
      "type": "WhereFilterNode",
      "parents": [
        "ctr_6"
      ],
      "metrics": []
    },
    "ctr_6": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "jts_0"
      ],
      "metrics": []
    },
    "jts_0": {
      "type": "JoinToTimeSpineNode",
      "parents": [
        "am_4",
        "pfe_15"
      ],
      "metrics": []
    },
    "am_4": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_13"
      ],
      "metrics": []
    },
    "pfe_13": {
      "type": "SelectorNode",
      "parents": [
        "wcc_4"
      ],
      "metrics": []
    },
    "wcc_4": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_12"
      ],
      "metrics": []
    },
    "pfe_12": {
      "type": "SelectorNode",
      "parents": [
        "jso_3"
      ],
      "metrics": []
    },
    "jso_3": {
      "type": "JoinOnEntitiesNode",
      "parents": [
        "ctr_4",
        "pfe_11"
      ],
      "metrics": []
    },
    "ctr_4": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10001"
      ],
      "metrics": []
    },
    "pfe_11": {
      "type": "SelectorNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "pfe_15": {
      "type": "SelectorNode",
      "parents": [
        "ctr_5"
      ],
      "metrics": []
    },
    "ctr_5": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "pfe_14"
      ],
      "metrics": []
    },
    "pfe_14": {
      "type": "SelectorNode",
      "parents": [
        "as_0"
      ],
      "metrics": []
    },
    "as_0": {
      "type": "AliasSpecsNode",
      "parents": [
        "rss_10000"
      ],
      "metrics": []
    },
    "rss_10000": {
      "type": "ReadSqlSourceNode",
      "parents": [],
      "metrics": []
    }
  },
  "after": {
    "wrd_1": {
      "type": "WriteToResultDataTableNode",
      "parents": [
        "obl_1"
      ],
      "metrics": []
    },
    "obl_1": {
      "type": "OrderByLimitNode",
      "parents": [
        "cao_3"
      ],
      "metrics": []
    },
    "cao_3": {
      "type": "CombineAggregatedOutputsNode",
      "parents": [
        "cm_10",
        "cm_9",
        "cm_15",
        "cm_8",
        "cm_13"
      ],
      "metrics": []
    },
    "cm_10": {
      "type": "ComputeMetricsNode",
      "parents": [
        "cm_9"
      ],
      "metrics": [
        "signup_index"
      ]
    },
    "cm_9": {
      "type": "ComputeMetricsNode",
      "parents": [
        "cao_2"
      ],
      "metrics": [
        "orders_per_signup"
      ]
    },
    "cao_2": {
      "type": "CombineAggregatedOutputsNode",
      "parents": [
        "cm_7",
        "cm_8"
      ],
      "metrics": []
    },
    "cm_7": {
      "type": "ComputeMetricsNode",
      "parents": [
        "am_0"
      ],
      "metrics": [
        "order_lines"
      ]
    },
    "am_0": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_2"
      ],
      "metrics": []
    },
    "pfe_2": {
      "type": "SelectorNode",
      "parents": [
        "wcc_0"
      ],
      "metrics": []
    },
    "wcc_0": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_1"
      ],
      "metrics": []
    },
    "pfe_1": {
      "type": "SelectorNode",
      "parents": [
        "jso_0"
      ],
      "metrics": []
    },
    "jso_0": {
      "type": "JoinOnEntitiesNode",
      "parents": [
        "ctr_0",
        "pfe_0"
      ],
      "metrics": []
    },
    "ctr_0": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10001"
      ],
      "metrics": []
    },
    "sma_10001": {
      "type": "MetricTimeDimensionTransformNode",
      "parents": [
        "rss_10001"
      ],
      "metrics": []
    },
    "rss_10001": {
      "type": "ReadSqlSourceNode",
      "parents": [],
      "metrics": []
    },
    "pfe_0": {
      "type": "SelectorNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "sma_10002": {
      "type": "MetricTimeDimensionTransformNode",
      "parents": [
        "rss_10004"
      ],
      "metrics": []
    },
    "rss_10004": {
      "type": "ReadSqlSourceNode",
      "parents": [],
      "metrics": []
    },
    "cm_8": {
      "type": "ComputeMetricsNode",
      "parents": [
        "am_1"
      ],
      "metrics": [
        "user_signups"
      ]
    },
    "am_1": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_4"
      ],
      "metrics": []
    },
    "pfe_4": {
      "type": "SelectorNode",
      "parents": [
        "wcc_1"
      ],
      "metrics": []
    },
    "wcc_1": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_3"
      ],
      "metrics": []
    },
    "pfe_3": {
      "type": "SelectorNode",
      "parents": [
        "ctr_1"
      ],
      "metrics": []
    },
    "ctr_1": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "cm_15": {
      "type": "ComputeMetricsNode",
      "parents": [
        "am_6"
      ],
      "metrics": [
        "gross_revenue",
        "units_sold",
        "order_lines"
      ]
    },
    "am_6": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_21"
      ],
      "metrics": []
    },
    "pfe_21": {
      "type": "SelectorNode",
      "parents": [
        "wcc_7"
      ],
      "metrics": []
    },
    "wcc_7": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_20"
      ],
      "metrics": []
    },
    "pfe_20": {
      "type": "SelectorNode",
      "parents": [
        "jso_5"
      ],
      "metrics": []
    },
    "jso_5": {
      "type": "JoinOnEntitiesNode",
      "parents": [
        "ctr_8",
        "pfe_19"
      ],
      "metrics": []
    },
    "ctr_8": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10001"
      ],
      "metrics": []
    },
    "pfe_19": {
      "type": "SelectorNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "cm_13": {
      "type": "ComputeMetricsNode",
      "parents": [
        "wcc_5"
      ],
      "metrics": [
        "calendar_order_lines"
      ]
    },
    "wcc_5": {
      "type": "WhereFilterNode",
      "parents": [
        "ctr_6"
      ],
      "metrics": []
    },
    "ctr_6": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "jts_0"
      ],
      "metrics": []
    },
    "jts_0": {
      "type": "JoinToTimeSpineNode",
      "parents": [
        "am_4",
        "pfe_15"
      ],
      "metrics": []
    },
    "am_4": {
      "type": "AggregateSimpleMetricInputsNode",
      "parents": [
        "pfe_13"
      ],
      "metrics": []
    },
    "pfe_13": {
      "type": "SelectorNode",
      "parents": [
        "wcc_4"
      ],
      "metrics": []
    },
    "wcc_4": {
      "type": "WhereFilterNode",
      "parents": [
        "pfe_12"
      ],
      "metrics": []
    },
    "pfe_12": {
      "type": "SelectorNode",
      "parents": [
        "jso_3"
      ],
      "metrics": []
    },
    "jso_3": {
      "type": "JoinOnEntitiesNode",
      "parents": [
        "ctr_4",
        "pfe_11"
      ],
      "metrics": []
    },
    "ctr_4": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "sma_10001"
      ],
      "metrics": []
    },
    "pfe_11": {
      "type": "SelectorNode",
      "parents": [
        "sma_10002"
      ],
      "metrics": []
    },
    "pfe_15": {
      "type": "SelectorNode",
      "parents": [
        "ctr_5"
      ],
      "metrics": []
    },
    "ctr_5": {
      "type": "ConstrainTimeRangeNode",
      "parents": [
        "pfe_14"
      ],
      "metrics": []
    },
    "pfe_14": {
      "type": "SelectorNode",
      "parents": [
        "as_0"
      ],
      "metrics": []
    },
    "as_0": {
      "type": "AliasSpecsNode",
      "parents": [
        "rss_10000"
      ],
      "metrics": []
    },
    "rss_10000": {
      "type": "ReadSqlSourceNode",
      "parents": [],
      "metrics": []
    }
  },
  "scan": {
    "rewrites": {
      "cm_0": "cm_7",
      "cm_1": "cm_8",
      "cao_0": "cao_2",
      "cm_2": "cm_9",
      "cm_3": "cm_10",
      "cm_4": "cm_11",
      "cm_5": "cm_12",
      "cm_6": "cm_13",
      "cao_1": "cao_3",
      "obl_0": "obl_1",
      "wrd_0": "wrd_1"
    },
    "rounds": [
      {
        "group": "cao_0",
        "right": "cm_7",
        "attempts": []
      },
      {
        "group": "cao_0",
        "right": "cm_8",
        "attempts": [
          {
            "left": "cm_7",
            "blocked": {
              "left": "jso_0",
              "right": "ctr_1",
              "reason": "parent counts are unequal"
            }
          }
        ]
      },
      {
        "group": "cao_1",
        "right": "cm_10",
        "attempts": []
      },
      {
        "group": "cao_1",
        "right": "cm_9",
        "attempts": [
          {
            "left": "cm_10",
            "blocked": {
              "left": "cm_9",
              "right": "cao_2",
              "reason": "right node is of type CombineAggregatedOutputsNode which is not yet handled"
            }
          }
        ]
      },
      {
        "group": "cao_1",
        "right": "cm_11",
        "attempts": [
          {
            "left": "cm_10",
            "blocked": {
              "left": "cao_2",
              "right": "pfe_7",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_9",
            "blocked": {
              "left": "cao_2",
              "right": "am_2",
              "reason": "parent counts are unequal"
            }
          }
        ]
      },
      {
        "group": "cao_1",
        "right": "cm_12",
        "attempts": [
          {
            "left": "cm_10",
            "blocked": {
              "left": "cao_2",
              "right": "pfe_10",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_9",
            "blocked": {
              "left": "cao_2",
              "right": "am_3",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_11",
            "out": "cm_14"
          }
        ]
      },
      {
        "group": "cao_1",
        "right": "cm_7",
        "attempts": [
          {
            "left": "cm_10",
            "blocked": {
              "left": "cao_2",
              "right": "pfe_2",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_9",
            "blocked": {
              "left": "cao_2",
              "right": "am_0",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_14",
            "out": "cm_15"
          }
        ]
      },
      {
        "group": "cao_1",
        "right": "cm_8",
        "attempts": [
          {
            "left": "cm_10",
            "blocked": {
              "left": "cao_2",
              "right": "pfe_4",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_9",
            "blocked": {
              "left": "cao_2",
              "right": "am_1",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_15",
            "blocked": {
              "left": "jso_5",
              "right": "ctr_1",
              "reason": "parent counts are unequal"
            }
          }
        ]
      },
      {
        "group": "cao_1",
        "right": "cm_13",
        "attempts": [
          {
            "left": "cm_10",
            "blocked": {
              "left": "cao_2",
              "right": "ctr_6",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_9",
            "blocked": {
              "left": "cao_2",
              "right": "wcc_5",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_15",
            "blocked": {
              "left": "wcc_7",
              "right": "jts_0",
              "reason": "parent counts are unequal"
            }
          },
          {
            "left": "cm_8",
            "blocked": {
              "left": "wcc_1",
              "right": "jts_0",
              "reason": "parent counts are unequal"
            }
          }
        ]
      }
    ],
    "temporary": {
      "cm_14": {
        "type": "ComputeMetricsNode",
        "parents": [
          "am_5"
        ],
        "metrics": [
          "gross_revenue",
          "units_sold"
        ]
      },
      "am_5": {
        "type": "AggregateSimpleMetricInputsNode",
        "parents": [
          "pfe_18"
        ],
        "metrics": []
      },
      "pfe_18": {
        "type": "SelectorNode",
        "parents": [
          "wcc_6"
        ],
        "metrics": []
      },
      "wcc_6": {
        "type": "WhereFilterNode",
        "parents": [
          "pfe_17"
        ],
        "metrics": []
      },
      "pfe_17": {
        "type": "SelectorNode",
        "parents": [
          "jso_4"
        ],
        "metrics": []
      },
      "jso_4": {
        "type": "JoinOnEntitiesNode",
        "parents": [
          "ctr_7",
          "pfe_16"
        ],
        "metrics": []
      },
      "ctr_7": {
        "type": "ConstrainTimeRangeNode",
        "parents": [
          "sma_10001"
        ],
        "metrics": []
      },
      "pfe_16": {
        "type": "SelectorNode",
        "parents": [
          "sma_10002"
        ],
        "metrics": []
      },
      "cm_11": {
        "type": "ComputeMetricsNode",
        "parents": [
          "am_2"
        ],
        "metrics": [
          "gross_revenue"
        ]
      },
      "cm_12": {
        "type": "ComputeMetricsNode",
        "parents": [
          "am_3"
        ],
        "metrics": [
          "units_sold"
        ]
      }
    }
  },
  "stages": [
    {
      "stage": "SQL plan",
      "nodes": 77,
      "selects": 59,
      "columns": 980
    },
    {
      "stage": "SqlColumnPrunerOptimizer",
      "nodes": 77,
      "selects": 59,
      "columns": 254
    },
    {
      "stage": "SqlRewritingSubQueryReducer",
      "nodes": 42,
      "selects": 24,
      "columns": 108
    },
    {
      "stage": "SqlTableAliasSimplifier",
      "nodes": 42,
      "selects": 24,
      "columns": 108
    }
  ],
  "sql": "-- Combine Aggregated Outputs\n-- Order By ['metric_time__day', 'gross_revenue', 'user__region'] Limit 20\n-- Write to DataTable\nWITH sma_10001_cte AS (\n  -- Read Elements From Semantic Model 'order_detail'\n  -- Metric Time Dimension 'ordered_on'\n  SELECT\n    DATE_TRUNC('day', ordered_at) AS metric_time__day\n    , user_id AS user\n    , 1 AS __calendar_order_lines\n    , line_amount AS __gross_revenue\n    , 1 AS __order_lines\n    , quantity AS __units_sold\n  FROM rendered_query_1.order_detail order_detail_src_10000\n)\n\n, sma_10002_cte AS (\n  -- Read Elements From Semantic Model 'user'\n  -- Metric Time Dimension 'registered_on'\n  SELECT\n    DATE_TRUNC('day', created_at) AS metric_time__day\n    , user_id AS user\n    , region\n    , is_vip AS vip_flag\n    , region AS user__region\n    , is_vip AS user__vip_flag\n    , 1 AS __user_signups\n  FROM rendered_query_1.user user_src_10000\n)\n\n, cm_8_cte AS (\n  -- Constrain Output with WHERE\n  -- Select: ['__user_signups', 'user__region', 'user__vip_flag', 'metric_time__day']\n  -- Aggregate Inputs for Simple Metrics\n  -- Compute Metrics via Expressions\n  SELECT\n    metric_time__day\n    , user__region\n    , user__vip_flag\n    , SUM(user_signups) AS user_signups\n  FROM (\n    -- Read From CTE For node_id=sma_10002\n    -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]\n    -- Select: ['__user_signups', 'user__region', 'user__vip_flag', 'metric_time__day']\n    SELECT\n      metric_time__day\n      , user__region\n      , user__vip_flag\n      , __user_signups AS user_signups\n    FROM sma_10002_cte\n    WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'\n  ) subq_20\n  WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)\n  GROUP BY\n    metric_time__day\n    , user__region\n    , user__vip_flag\n)\n\n, cm_9_cte AS (\n  -- Compute Metrics via Expressions\n  SELECT\n    metric_time__day\n    , user__region\n    , user__vip_flag\n    , CAST(order_lines AS DOUBLE PRECISION) / CAST(NULLIF(user_signups, 0) AS DOUBLE PRECISION) AS orders_per_signup\n  FROM (\n    -- Combine Aggregated Outputs\n    SELECT\n      COALESCE(subq_17.metric_time__day, cm_8_cte.metric_time__day) AS metric_time__day\n      , COALESCE(subq_17.user__region, cm_8_cte.user__region) AS user__region\n      , COALESCE(subq_17.user__vip_flag, cm_8_cte.user__vip_flag) AS user__vip_flag\n      , MAX(subq_17.order_lines) AS order_lines\n      , MAX(cm_8_cte.user_signups) AS user_signups\n    FROM (\n      -- Constrain Output with WHERE\n      -- Select: ['__order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']\n      -- Aggregate Inputs for Simple Metrics\n      -- Compute Metrics via Expressions\n      SELECT\n        metric_time__day\n        , user__region\n        , user__vip_flag\n        , SUM(order_lines) AS order_lines\n      FROM (\n        -- Join Standard Outputs\n        -- Select: ['__order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']\n        SELECT\n          subq_8.metric_time__day AS metric_time__day\n          , sma_10002_cte.region AS user__region\n          , sma_10002_cte.vip_flag AS user__vip_flag\n          , subq_8.__order_lines AS order_lines\n        FROM (\n          -- Read From CTE For node_id=sma_10001\n          -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]\n          SELECT\n            metric_time__day\n            , sma_10001_cte.user\n            , __order_lines\n          FROM sma_10001_cte\n          WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'\n        ) subq_8\n        LEFT OUTER JOIN\n          sma_10002_cte\n        ON\n          subq_8.user = sma_10002_cte.user\n      ) subq_13\n      WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)\n      GROUP BY\n        metric_time__day\n        , user__region\n        , user__vip_flag\n    ) subq_17\n    FULL OUTER JOIN\n      cm_8_cte\n    ON\n      (\n        subq_17.user__region = cm_8_cte.user__region\n      ) AND (\n        subq_17.user__vip_flag = cm_8_cte.user__vip_flag\n      ) AND (\n        subq_17.metric_time__day = cm_8_cte.metric_time__day\n      )\n    GROUP BY\n      COALESCE(subq_17.metric_time__day, cm_8_cte.metric_time__day)\n      , COALESCE(subq_17.user__region, cm_8_cte.user__region)\n      , COALESCE(subq_17.user__vip_flag, cm_8_cte.user__vip_flag)\n  ) subq_25\n)\n\nSELECT\n  COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_39.user__region, subq_57.user__region) AS user__region\n  , COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_39.metric_time__day, subq_57.metric_time__day) AS metric_time__day\n  , COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_39.user__vip_flag, subq_57.user__vip_flag) AS user__vip_flag\n  , MAX(subq_27.signup_index) AS signup_index\n  , MAX(subq_28.orders_per_signup) AS orders_per_signup\n  , MAX(subq_38.gross_revenue) AS gross_revenue\n  , MAX(subq_38.units_sold) AS units_sold\n  , MAX(subq_38.order_lines) AS order_lines\n  , MAX(subq_39.user_signups) AS user_signups\n  , COALESCE(MAX(subq_57.calendar_order_lines), 0) AS calendar_order_lines\nFROM (\n  -- Compute Metrics via Expressions\n  SELECT\n    metric_time__day\n    , user__region\n    , user__vip_flag\n    , orders_per_signup * 100 AS signup_index\n  FROM (\n    -- Read From CTE For node_id=cm_9\n    SELECT\n      metric_time__day\n      , user__region\n      , user__vip_flag\n      , orders_per_signup\n    FROM cm_9_cte\n  ) subq_26\n) subq_27\nFULL OUTER JOIN (\n  -- Read From CTE For node_id=cm_9\n  SELECT\n    metric_time__day\n    , user__region\n    , user__vip_flag\n    , orders_per_signup\n  FROM cm_9_cte\n) subq_28\nON\n  (\n    subq_27.user__region = subq_28.user__region\n  ) AND (\n    subq_27.user__vip_flag = subq_28.user__vip_flag\n  ) AND (\n    subq_27.metric_time__day = subq_28.metric_time__day\n  )\nFULL OUTER JOIN (\n  -- Constrain Output with WHERE\n  -- Select: ['__gross_revenue', '__units_sold', '__order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']\n  -- Aggregate Inputs for Simple Metrics\n  -- Compute Metrics via Expressions\n  SELECT\n    metric_time__day\n    , user__region\n    , user__vip_flag\n    , SUM(gross_revenue) AS gross_revenue\n    , SUM(units_sold) AS units_sold\n    , SUM(order_lines) AS order_lines\n  FROM (\n    -- Join Standard Outputs\n    -- Select: ['__gross_revenue', '__units_sold', '__order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']\n    SELECT\n      subq_30.metric_time__day AS metric_time__day\n      , sma_10002_cte.region AS user__region\n      , sma_10002_cte.vip_flag AS user__vip_flag\n      , subq_30.__gross_revenue AS gross_revenue\n      , subq_30.__order_lines AS order_lines\n      , subq_30.__units_sold AS units_sold\n    FROM (\n      -- Read From CTE For node_id=sma_10001\n      -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]\n      SELECT\n        metric_time__day\n        , sma_10001_cte.user\n        , __gross_revenue\n        , __order_lines\n        , __units_sold\n      FROM sma_10001_cte\n      WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'\n    ) subq_30\n    LEFT OUTER JOIN\n      sma_10002_cte\n    ON\n      subq_30.user = sma_10002_cte.user\n  ) subq_34\n  WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)\n  GROUP BY\n    metric_time__day\n    , user__region\n    , user__vip_flag\n) subq_38\nON\n  (\n    COALESCE(subq_27.user__region, subq_28.user__region) = subq_38.user__region\n  ) AND (\n    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag) = subq_38.user__vip_flag\n  ) AND (\n    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day) = subq_38.metric_time__day\n  )\nFULL OUTER JOIN (\n  -- Read From CTE For node_id=cm_8\n  SELECT\n    metric_time__day\n    , user__region\n    , user__vip_flag\n    , user_signups\n  FROM cm_8_cte\n) subq_39\nON\n  (\n    COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region) = subq_39.user__region\n  ) AND (\n    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag) = subq_39.user__vip_flag\n  ) AND (\n    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day) = subq_39.metric_time__day\n  )\nFULL OUTER JOIN (\n  -- Compute Metrics via Expressions\n  SELECT\n    metric_time__day\n    , user__region\n    , user__vip_flag\n    , COALESCE(__calendar_order_lines, 0) AS calendar_order_lines\n  FROM (\n    -- Constrain Output with WHERE\n    SELECT\n      calendar_order_lines AS __calendar_order_lines\n      , user__region\n      , user__vip_flag\n      , metric_time__day\n    FROM (\n      -- Join to Time Spine Dataset\n      -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]\n      SELECT\n        subq_53.metric_time__day AS metric_time__day\n        , subq_48.user__region AS user__region\n        , subq_48.user__vip_flag AS user__vip_flag\n        , subq_48.__calendar_order_lines AS calendar_order_lines\n      FROM (\n        -- Read From Time Spine 'mf_time_spine'\n        -- Change Column Aliases\n        -- Select: ['metric_time__day']\n        -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]\n        -- Select: ['metric_time__day']\n        SELECT\n          ds AS metric_time__day\n        FROM rendered_query_1.mf_time_spine time_spine_src_10000\n        WHERE ds BETWEEN '2024-01-01' AND '2024-01-07'\n      ) subq_53\n      LEFT OUTER JOIN (\n        -- Constrain Output with WHERE\n        -- Select: ['__calendar_order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']\n        -- Aggregate Inputs for Simple Metrics\n        SELECT\n          metric_time__day\n          , user__region\n          , user__vip_flag\n          , SUM(calendar_order_lines) AS __calendar_order_lines\n        FROM (\n          -- Join Standard Outputs\n          -- Select: ['__calendar_order_lines', 'user__region', 'user__vip_flag', 'metric_time__day']\n          SELECT\n            subq_41.metric_time__day AS metric_time__day\n            , sma_10002_cte.region AS user__region\n            , sma_10002_cte.vip_flag AS user__vip_flag\n            , subq_41.__calendar_order_lines AS calendar_order_lines\n          FROM (\n            -- Read From CTE For node_id=sma_10001\n            -- Constrain Time Range to [2024-01-01T00:00:00, 2024-01-07T00:00:00]\n            SELECT\n              metric_time__day\n              , sma_10001_cte.user\n              , __calendar_order_lines\n            FROM sma_10001_cte\n            WHERE metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'\n          ) subq_41\n          LEFT OUTER JOIN\n            sma_10002_cte\n          ON\n            subq_41.user = sma_10002_cte.user\n        ) subq_45\n        WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)\n        GROUP BY\n          metric_time__day\n          , user__region\n          , user__vip_flag\n      ) subq_48\n      ON\n        subq_53.metric_time__day = subq_48.metric_time__day\n      WHERE subq_53.metric_time__day BETWEEN '2024-01-01' AND '2024-01-07'\n    ) subq_55\n    WHERE (user__region IN ('east', 'west')) AND (user__vip_flag)\n  ) subq_56\n) subq_57\nON\n  (\n    COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_39.user__region) = subq_57.user__region\n  ) AND (\n    COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_39.user__vip_flag) = subq_57.user__vip_flag\n  ) AND (\n    COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_39.metric_time__day) = subq_57.metric_time__day\n  )\nGROUP BY\n  COALESCE(subq_27.metric_time__day, subq_28.metric_time__day, subq_38.metric_time__day, subq_39.metric_time__day, subq_57.metric_time__day)\n  , COALESCE(subq_27.user__region, subq_28.user__region, subq_38.user__region, subq_39.user__region, subq_57.user__region)\n  , COALESCE(subq_27.user__vip_flag, subq_28.user__vip_flag, subq_38.user__vip_flag, subq_39.user__vip_flag, subq_57.user__vip_flag)\nORDER BY metric_time__day, gross_revenue DESC, user__region\nLIMIT 20\n"
};
