package com.shadowbase.cdc.replay;

import java.sql.Connection;
import java.sql.SQLException;

/** Opens a connection to the shadow database. The replayer opens one per batch and closes it again. */
@FunctionalInterface
public interface ConnectionProvider {

    Connection open() throws SQLException;
}
