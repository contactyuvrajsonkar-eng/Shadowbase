package com.shadowbase.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

import org.junit.jupiter.api.Test;

class SqlPlanExecutorTest {

    private static final String UPDATE_SQL =
            "UPDATE public.orders SET status = ? WHERE id = ?";

    @Test
    void bindsParametersAndReturnsAffectedRowCount() throws SQLException {
        JdbcStub jdbc = new JdbcStub(false, 1);
        var plan = new DebeziumSqlMapper.SqlPlan(
                UPDATE_SQL,
                List.of("TRAFFIC_UPDATED", 11L));

        int affectedRows =
                new SqlPlanExecutor().execute(jdbc.connection(), plan);

        assertEquals(1, affectedRows);
        assertEquals(UPDATE_SQL, jdbc.preparedSql);
        assertEquals(List.of(1, 2), jdbc.parameterIndexes);
        assertEquals(List.of("TRAFFIC_UPDATED", 11L), jdbc.parameterValues);
        assertEquals(0, jdbc.commitCalls);
    }

    @Test
    void rejectsAutoCommitConnectionBeforePreparingSql() {
        JdbcStub jdbc = new JdbcStub(true, 1);
        var plan = new DebeziumSqlMapper.SqlPlan(
                UPDATE_SQL,
                List.of("TRAFFIC_UPDATED", 11L));

        assertThrows(SQLException.class,
                () -> new SqlPlanExecutor().execute(jdbc.connection(), plan));

        assertEquals(0, jdbc.prepareCalls);
    }

    @Test
    void rejectsUpdateThatAffectsNoRows() {
        JdbcStub jdbc = new JdbcStub(false, 0);
        var plan = new DebeziumSqlMapper.SqlPlan(
                UPDATE_SQL,
                List.of("TRAFFIC_UPDATED", 11L));

        assertThrows(SQLException.class,
                () -> new SqlPlanExecutor().execute(jdbc.connection(), plan));
    }

    @Test
    void serviceCommitsDatabaseAfterSuccessfulReplay() throws SQLException {
        JdbcStub jdbc = new JdbcStub(false, 1);

        OptionalInt result = new DebeziumReplayService()
                .replayAndCommitDatabase(
                        jdbc.connection(),
                        keyRecord(),
                        event("d"));

        assertEquals(OptionalInt.of(1), result);
        assertEquals(1, jdbc.commitCalls);
        assertEquals(0, jdbc.rollbackCalls);
        assertEquals(1, jdbc.prepareCalls);
    }

    @Test
    void serviceRollsBackWhenSqlExecutionFails() {
        JdbcStub jdbc = new JdbcStub(false, 1);
        jdbc.executionFailure = new SQLException("Simulated database error");

        assertThrows(SQLException.class,
                () -> new DebeziumReplayService().replayAndCommitDatabase(
                        jdbc.connection(),
                        keyRecord(),
                        event("d")));

        assertEquals(0, jdbc.commitCalls);
        assertEquals(1, jdbc.rollbackCalls);
    }

    @Test
    void serviceRollsBackWhenEventIsInvalid() {
        JdbcStub jdbc = new JdbcStub(false, 1);

        assertThrows(IllegalArgumentException.class,
                () -> new DebeziumReplayService().replayAndCommitDatabase(
                        jdbc.connection(),
                        keyRecord(),
                        event("x")));

        assertEquals(0, jdbc.prepareCalls);
        assertEquals(0, jdbc.commitCalls);
        assertEquals(1, jdbc.rollbackCalls);
    }

    @Test
    void tombstoneReturnsEmptyWithoutDatabaseWork() throws SQLException {
        JdbcStub jdbc = new JdbcStub(false, 1);

        OptionalInt result = new DebeziumReplayService()
                .replayAndCommitDatabase(
                        jdbc.connection(),
                        keyRecord(),
                        null);

        assertEquals(OptionalInt.empty(), result);
        assertEquals(0, jdbc.prepareCalls);
        assertEquals(0, jdbc.commitCalls);
        assertEquals(0, jdbc.rollbackCalls);
    }

    private static Map<String, Object> keyRecord() {
        return Map.of("payload", Map.of("id", 11L));
    }

    private static Map<String, Object> event(String operation) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("before", null);
        payload.put("after", null);
        payload.put("source", Map.of(
                "db", "shadowbase_prod",
                "schema", "public",
                "table", "orders"));
        payload.put("op", operation);

        return Map.of("payload", payload);
    }

    private static final class JdbcStub {

        private final boolean autoCommit;
        private final int affectedRows;
        private final List<Integer> parameterIndexes = new ArrayList<>();
        private final List<Object> parameterValues = new ArrayList<>();

        private String preparedSql;
        private int prepareCalls;
        private int commitCalls;
        private int rollbackCalls;
        private SQLException executionFailure;

        private JdbcStub(boolean autoCommit, int affectedRows) {
            this.autoCommit = autoCommit;
            this.affectedRows = affectedRows;
        }

        private Connection connection() {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[] {Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getAutoCommit" -> autoCommit;
                        case "prepareStatement" -> {
                            prepareCalls++;
                            preparedSql = (String) args[0];
                            yield preparedStatement();
                        }
                        case "commit" -> {
                            commitCalls++;
                            yield null;
                        }
                        case "rollback" -> {
                            rollbackCalls++;
                            yield null;
                        }
                        case "isClosed" -> false;
                        case "close" -> null;
                        case "toString" -> "JdbcStubConnection";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> defaultValue(method.getReturnType());
                    });
        }

        private PreparedStatement preparedStatement() {
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[] {PreparedStatement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setObject" -> {
                            parameterIndexes.add((Integer) args[0]);
                            parameterValues.add(args[1]);
                            yield null;
                        }
                        case "executeUpdate" -> {
                            if (executionFailure != null) {
                                throw executionFailure;
                            }
                            yield affectedRows;
                        }
                        case "isClosed" -> false;
                        case "close" -> null;
                        case "toString" -> "JdbcStubPreparedStatement";
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        default -> defaultValue(method.getReturnType());
                    });
        }
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == float.class) {
            return 0.0f;
        }
        if (type == double.class) {
            return 0.0d;
        }
        if (type == char.class) {
            return '\0';
        }
        return null;
    }
}