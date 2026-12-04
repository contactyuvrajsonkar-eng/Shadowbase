package com.shadowbase.cdc.replay;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

import com.shadowbase.replay.DebeziumSqlMapper.SqlPlan;

/**
 * Runs a plan with a PreparedStatement in its own transaction: commit when it worked,
 * rollback when it failed. Every value is a bound parameter, never part of the SQL text.
 */
public final class JdbcPlanExecutor implements PlanExecutor {

    @Override
    public int execute(Connection connection, SqlPlan plan) throws SQLException {
        connection.setAutoCommit(false); // we decide when the transaction ends
        try (PreparedStatement statement = connection.prepareStatement(plan.sql())) {
            List<Object> parameters = plan.parameters();
            for (int i = 0; i < parameters.size(); i++) {
                statement.setObject(i + 1, parameters.get(i));
            }
            int rows = statement.executeUpdate();
            connection.commit();
            return rows;
        } catch (SQLException | RuntimeException e) {
            connection.rollback(); // an error leaves the PostgreSQL transaction unusable until rollback
            throw e;
        }
    }
}
