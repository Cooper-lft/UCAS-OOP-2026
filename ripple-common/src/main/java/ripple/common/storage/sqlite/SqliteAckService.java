// Copyright (c) 2023 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.common.storage.sqlite;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import ripple.common.entity.Ack;
import ripple.common.storage.AckService;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * @author Zhen Tang
 */
public class SqliteAckService implements AckService {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private SqliteStorage storage;
    private final AckLockPolicy locks;

    public SqliteStorage getStorage() {
        return storage;
    }

    private void setStorage(SqliteStorage storage) {
        this.storage = storage;
    }

    public SqliteAckService(SqliteStorage storage) {
        this(storage, configuredPolicy());
    }

    SqliteAckService(SqliteStorage storage, AckLockPolicy locks) {
        this.setStorage(storage);
        this.locks = locks;
    }

    private static AckLockPolicy configuredPolicy() {
        String stripes = System.getProperty("ripple.sqlite.ackLockStripes");
        return stripes == null ? new AckLockManager() : new StripedAckLockPolicy(Integer.parseInt(stripes));
    }

    @Override
    public boolean initAck(UUID messageUuid, List<Integer> nodeList) {
        Objects.requireNonNull(messageUuid, "messageUuid");
        try (LockHandle ignored = locks.acquire(messageUuid)) {
            String nodeListString = MAPPER.writeValueAsString(new HashSet<>(nodeList));
            String ackNodesString = MAPPER.writeValueAsString(new HashSet<>());
            Connection connection = this.getStorage().getConnection();
            String sql = "INSERT INTO [ack] ([message_uuid], [node_list], [ack_nodes]) VALUES (?,?,?);";
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, messageUuid.toString());
                statement.setString(2, nodeListString);
                statement.setString(3, ackNodesString);
                int count = statement.executeUpdate();
                return count == 1;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception exception) {
            exception.printStackTrace();
            return false;
        }
    }

    @Override
    public Ack getAck(UUID messageUuid) {
        try {
            Connection connection = this.getStorage().getConnection();
            String sql = "SELECT * FROM [ack] WHERE [message_uuid] = ?;";
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, messageUuid.toString());
                try (ResultSet resultSet = statement.executeQuery()) {

                    Ack ack = null;

                    if (resultSet.next()) {
                        ack = parseAck(resultSet);
                    }
                    return ack;
                }
            }
        } catch (Exception exception) {
            exception.printStackTrace();
            return null;
        }
    }

    private Ack parseAck(ResultSet resultSet) throws SQLException, JsonProcessingException {
        JavaType listType = MAPPER.getTypeFactory().constructCollectionType(HashSet.class, Integer.class);
        Ack ack = new Ack();
        ack.setMessageUuid(UUID.fromString(resultSet.getString("message_uuid")));
        ack.setNodeList(MAPPER.readValue(resultSet.getString("node_list"), listType));
        ack.setAckNodes(MAPPER.readValue(resultSet.getString("ack_nodes"), listType));
        return ack;
    }

    @Override
    public List<Ack> getAllAcks() {
        try {
            Connection connection = this.getStorage().getConnection();
            String sql = "SELECT * FROM [ack];";
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                try (ResultSet resultSet = statement.executeQuery()) {
                    List<Ack> ret = new ArrayList<>();
                    while (resultSet.next()) {
                        ret.add(this.parseAck(resultSet));
                    }
                    return ret;
                }
            }
        } catch (Exception exception) {
            exception.printStackTrace();
            return null;
        }
    }

    @Override
    public boolean recordAck(UUID messageUuid, int serverId) {
        Objects.requireNonNull(messageUuid, "messageUuid");
        try (LockHandle ignored = locks.acquire(messageUuid)) {
            Ack ack = this.getAck(messageUuid);
            if (!ack.getAckNodes().contains(serverId)) {
                ack.getAckNodes().add(serverId);
            }
            String newAckNodes = MAPPER.writeValueAsString(ack.getAckNodes());
            Connection connection = this.getStorage().getConnection();
            String sql = "UPDATE [ack] SET [ack_nodes] = ? WHERE [message_uuid] = ?;";
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, newAckNodes);
                statement.setString(2, messageUuid.toString());
                int count = statement.executeUpdate();
                return count == 1;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception exception) {
            exception.printStackTrace();
            return false;
        }
    }

    @Override
    public boolean removeAck(UUID messageUuid) {
        Objects.requireNonNull(messageUuid, "messageUuid");
        try (LockHandle ignored = locks.acquire(messageUuid)) {
            Ack ack = this.getAck(messageUuid);
            if (ack == null) {
                return false;
            }
            Connection connection = this.getStorage().getConnection();
            String sql = "DELETE FROM [ack] WHERE [message_uuid] = ?;";
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, messageUuid.toString());
                int count = statement.executeUpdate();
                return count == 1;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception exception) {
            exception.printStackTrace();
            return false;
        }
    }
}
