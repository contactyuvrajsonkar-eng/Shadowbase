package com.shadowbase.cdc.replay;

import java.sql.Connection;
import java.sql.SQLException;

import com.shadowbase.replay.DebeziumSqlMapper.SqlPlan;

/** Runs one SQL plan on the shadow database. */
@FunctionalInterface
public interface PlanExecutor {

    /** Runs the plan in its own transaction and returns the number of rows it changed. */
    int execute(Connection connection, SqlPlan plan) throws SQLException;
}
