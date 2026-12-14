package com.shadowbase.replay;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Objects;

public final class SqlPlanExecutor {

    /**
     * Executes a mapper-generated plan using the supplied sandbox connection.
     * The caller owns the transaction and decides when to commit or roll back.
     *
     * @return the number of rows affected
     */
    public int execute(
            Connection sandboxConnection,
            DebeziumSqlMapper.SqlPlan plan) throws SQLException {

        Objects.requireNonNull(sandboxConnection, "sandboxConnection");
        Objects.requireNonNull(plan, "plan");

        if (sandboxConnection.getAutoCommit()) {
            throw new SQLException(
                    "Sandbox connection must have auto-commit disabled before replay.");
        }

        String sql = plan.sql().stripLeading();
        boolean updatePlan = sql.regionMatches(true, 0, "UPDATE ", 0, 7);

        try (PreparedStatement statement =
                     sandboxConnection.prepareStatement(plan.sql())) {

            for (int i = 0; i < plan.parameters().size(); i++) {
                statement.setObject(i + 1, plan.parameters().get(i));
            }

            int affectedRows = statement.executeUpdate();

            if (updatePlan && affectedRows == 0) {
                throw new SQLException(
                        "UPDATE plan did not match a row in the sandbox database.");
            }

            return affectedRows;
        }
    }
}