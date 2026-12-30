// 历史对照源码。用于编译已修复 JDBC、保留原 ACK 锁的实验版本。

// Copyright (c) 2024 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.common.storage.sqlite;

import ripple.common.storage.RecycleStrategy;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Date;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

/**
 * @author Zhen Tang
 */
public class SqliteMaxNumberRecycleStrategy implements RecycleStrategy {
    private SqliteStorage storage;
    private int maxNumberOfMessages;

    public SqliteStorage getStorage() {
        return storage;
    }

    public void setStorage(SqliteStorage storage) {
        this.storage = storage;
    }

    public int getMaxNumberOfMessages() {
        return maxNumberOfMessages;
    }

    public void setMaxNumberOfMessages(int maxNumberOfMessages) {
        this.maxNumberOfMessages = maxNumberOfMessages;
    }

    public SqliteMaxNumberRecycleStrategy(SqliteStorage storage, int maxNumberOfMessages) {
        this.setStorage(storage);
        this.setMaxNumberOfMessages(maxNumberOfMessages);
    }

    @Override
    public synchronized void recycle(String applicationName, String key) {
        try {
            Connection connection = this.getStorage().getConnection();
            String sql = "SELECT * FROM [message] WHERE [item_application_name] = ? AND [item_key] = ?;";
            Set<UUID> before = new HashSet<>();
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, applicationName);
                statement.setString(2, key);
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        before.add(UUID.fromString(resultSet.getString("uuid")));
                    }
                }
            }

            sql = "SELECT * FROM [message] WHERE [item_application_name] = ? AND [item_key] = ? ORDER BY [last_update] DESC LIMIT ?;";
            Date lastUpdate = null;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, applicationName);
                statement.setString(2, key);
                statement.setInt(3, this.getMaxNumberOfMessages());
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        lastUpdate = new Date(resultSet.getLong("last_update"));
                    }
                }
            }
            if (lastUpdate != null) {
                sql = "DELETE FROM [message] WHERE [item_application_name] = ? AND [item_key] = ? AND [last_update] < ?";
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setString(1, applicationName);
                    statement.setString(2, key);
                    statement.setLong(3, lastUpdate.getTime());
                    statement.executeUpdate();
                }
            }

            sql = "SELECT * FROM [message] WHERE [item_application_name] = ? AND [item_key] = ?;";
            Set<UUID> after = new HashSet<>();
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, applicationName);
                statement.setString(2, key);
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        after.add(UUID.fromString(resultSet.getString("uuid")));
                    }
                }
            }

            for (UUID messageUuid : before) {
                if (!after.contains(messageUuid)) {
                    this.getStorage().getAckService().removeAck(messageUuid);
                }
            }
        } catch (SQLException exception) {
            exception.printStackTrace();
        }
    }
}
