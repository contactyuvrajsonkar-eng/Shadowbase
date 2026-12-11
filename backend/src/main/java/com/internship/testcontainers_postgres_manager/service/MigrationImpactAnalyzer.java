package com.internship.testcontainers_postgres_manager.service;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import com.internship.testcontainers_postgres_manager.dto.MigrationWarning;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.Statements;
import net.sf.jsqlparser.statement.alter.Alter;
import net.sf.jsqlparser.statement.alter.AlterExpression;
import net.sf.jsqlparser.statement.alter.AlterOperation;

/** Best-effort, non-blocking analysis of migration impact using the JSqlParser AST. */
public final class MigrationImpactAnalyzer {

    public static final long HEAVY_USE_THRESHOLD = 5;

    public List<MigrationWarning> analyze(String script, SandboxTelemetry telemetry) {
        try {
            Statements statements = CCJSqlParserUtil.parseStatements(script);
            List<MigrationWarning> warnings = new ArrayList<>();

            for (Statement statement : statements.getStatements()) {
                if (!(statement instanceof Alter alter) || alter.getTable() == null
                        || alter.getAlterExpressions() == null) {
                    continue;
                }

                String tableName = alter.getTable().getName();
                for (AlterExpression action : alter.getAlterExpressions()) {
                    if (action.getOperation() != AlterOperation.DROP || action.getConstraintName() != null
                            || action.getIndex() != null) {
                        continue;
                    }

                    Set<String> droppedColumns = new LinkedHashSet<>();
                    addColumn(droppedColumns, action.getColumnName());

                    for (String columnName : droppedColumns) {
                        long observedUses = telemetry.columnUsageCount(tableName, columnName);
                        if (observedUses >= HEAVY_USE_THRESHOLD) {
                            warnings.add(new MigrationWarning(
                                    "HEAVILY_QUERIED_COLUMN_DROPPED",
                                    tableName,
                                    columnName,
                                    observedUses,
                                    HEAVY_USE_THRESHOLD,
                                    "Column '" + columnName + "' on table '" + tableName
                                            + "' was referenced by " + observedUses
                                            + " successful simulator statements; review the impact before removing it."));
                        }
                    }
                }
            }
            return List.copyOf(warnings);
        } catch (JSQLParserException | RuntimeException e) {
            // A parser limitation must not prevent PostgreSQL from validating/applying the migration.
            return List.of(new MigrationWarning(
                    "ANALYSIS_UNAVAILABLE", null, null, 0, HEAVY_USE_THRESHOLD,
                    "The migration could not be analyzed; it may still be applied, but column impact warnings are unavailable."));
        }
    }

    private static void addColumn(Set<String> columns, String rawName) {
        if (rawName == null || rawName.isBlank()) {
            return;
        }
        String name = rawName.trim();
        if (name.startsWith(String.valueOf((char) 34)) && name.endsWith(String.valueOf((char) 34))) {
            name = name.substring(1, name.length() - 1);
        }
        columns.add(name);
    }
}
