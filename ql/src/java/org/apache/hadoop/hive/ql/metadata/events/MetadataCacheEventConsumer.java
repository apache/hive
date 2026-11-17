/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hadoop.hive.ql.metadata.events;

import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.SQLForeignKey;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.messaging.AddForeignKeyMessage;
import org.apache.hadoop.hive.metastore.messaging.AlterTableMessage;
import org.apache.hadoop.hive.metastore.messaging.CommitTxnMessage;
import org.apache.hadoop.hive.metastore.messaging.MessageBuilder;
import org.apache.hadoop.hive.metastore.messaging.MessageDeserializer;
import org.apache.hadoop.hive.metastore.messaging.MessageFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Invalidates the tables in {@link TableVersionRegistry} that the HMS notification events changed.
 * An event it does not know, or cannot read, invalidates everything.
 */
public class MetadataCacheEventConsumer implements EventConsumer {
  private static final Logger LOG = LoggerFactory.getLogger(MetadataCacheEventConsumer.class);

  private Configuration conf;
  private final TableVersionRegistry registry;

  public MetadataCacheEventConsumer() {
    this(TableVersionRegistry.get());
  }

  MetadataCacheEventConsumer(TableVersionRegistry registry) {
    this.registry = registry;
  }

  @Override
  public Configuration getConf() {
    return conf;
  }

  @Override
  public void setConf(Configuration conf) {
    this.conf = conf;
  }

  @Override
  public void accept(NotificationEvent event) {
    try {
      handle(event);
    } catch (ReflectiveOperationException | RuntimeException e) {
      LOG.warn("Could not read notification event {}, invalidating the whole metadata cache", event, e);
      registry.invalidateAll();
    }
  }

  @Override
  public void onEventsMissed() {
    LOG.warn("Notification events were missed, invalidating the whole metadata cache");
    registry.invalidateAll();
  }

  private void handle(NotificationEvent event) throws ReflectiveOperationException {
    switch (event.getEventType()) {
      case MessageBuilder.CREATE_TABLE_EVENT, MessageBuilder.DROP_TABLE_EVENT, MessageBuilder.ADD_PARTITION_EVENT,
          MessageBuilder.ALTER_PARTITION_EVENT, MessageBuilder.ALTER_PARTITIONS_EVENT,
          MessageBuilder.DROP_PARTITION_EVENT, MessageBuilder.INSERT_EVENT, MessageBuilder.UPDATE_TBL_COL_STAT_EVENT,
          MessageBuilder.DELETE_TBL_COL_STAT_EVENT, MessageBuilder.UPDATE_PART_COL_STAT_EVENT,
          MessageBuilder.UPDATE_PART_COL_STAT_EVENT_BATCH, MessageBuilder.DELETE_PART_COL_STAT_EVENT,
          MessageBuilder.ADD_PRIMARYKEY_EVENT, MessageBuilder.ADD_UNIQUECONSTRAINT_EVENT,
          MessageBuilder.ADD_NOTNULLCONSTRAINT_EVENT, MessageBuilder.ADD_DEFAULTCONSTRAINT_EVENT,
          MessageBuilder.ADD_CHECKCONSTRAINT_EVENT, MessageBuilder.DROP_CONSTRAINT_EVENT,
          MessageBuilder.COMMIT_COMPACTION_EVENT, MessageBuilder.RELOAD_EVENT -> invalidateTable(event);
      case MessageBuilder.ALTER_TABLE_EVENT -> handleAlterTable(event);
      case MessageBuilder.ADD_FOREIGNKEY_EVENT -> handleAddForeignKey(event);
      case MessageBuilder.CREATE_DATABASE_EVENT, MessageBuilder.ALTER_DATABASE_EVENT,
          MessageBuilder.DROP_DATABASE_EVENT -> invalidateDatabase(event);
      // The data of transactional tables is cached by write ids; only their Table objects are by version
      case MessageBuilder.COMMIT_TXN_EVENT -> handleCommitTxn(event);
      case MessageBuilder.ABORT_TXN_EVENT, MessageBuilder.OPEN_TXN_EVENT, MessageBuilder.ALLOC_WRITE_ID_EVENT,
          MessageBuilder.ACID_WRITE_EVENT, MessageBuilder.BATCH_ACID_WRITE_EVENT, MessageBuilder.CREATE_FUNCTION_EVENT,
          MessageBuilder.DROP_FUNCTION_EVENT, MessageBuilder.CREATE_ISCHEMA_EVENT, MessageBuilder.ALTER_ISCHEMA_EVENT,
          MessageBuilder.DROP_ISCHEMA_EVENT, MessageBuilder.ADD_SCHEMA_VERSION_EVENT,
          MessageBuilder.ALTER_SCHEMA_VERSION_EVENT, MessageBuilder.DROP_SCHEMA_VERSION_EVENT,
          MessageBuilder.CREATE_CATALOG_EVENT, MessageBuilder.ALTER_CATALOG_EVENT, MessageBuilder.DROP_CATALOG_EVENT,
          MessageBuilder.CREATE_DATACONNECTOR_EVENT, MessageBuilder.ALTER_DATACONNECTOR_EVENT,
          MessageBuilder.DROP_DATACONNECTOR_EVENT, MessageBuilder.CONFIG_CHANGE_EVENT -> {
        // nothing the cache holds
      }
      default -> {
        LOG.warn("Unknown notification event type {}, invalidating the whole metadata cache", event.getEventType());
        registry.invalidateAll();
      }
    }
  }

  private void handleAlterTable(NotificationEvent event) throws ReflectiveOperationException {
    // The event has the new name only; a rename makes the old one stale too
    AlterTableMessage msg = deserializer(event).getAlterTableMessage(event.getMessage());
    Table before;
    try {
      before = msg.getTableObjBefore();
    } catch (Exception e) {
      // the message API declares a generic exception for an unreadable table
      throw new IllegalArgumentException("Could not read the table before in " + event.getEventType() + " event", e);
    }
    if (before != null) {
      registry.invalidateTable(before.getCatName(), before.getDbName(), before.getTableName());
    }
    invalidateTable(event);
  }

  private void handleAddForeignKey(NotificationEvent event) throws ReflectiveOperationException {
    invalidateTable(event);
    // the parent table has the constraint too
    AddForeignKeyMessage msg = deserializer(event).getAddForeignKeyMessage(event.getMessage());
    List<SQLForeignKey> foreignKeys;
    try {
      foreignKeys = msg.getForeignKeys();
    } catch (Exception e) {
      throw new IllegalArgumentException("Could not read the foreign keys in " + event.getEventType() + " event", e);
    }
    if (foreignKeys != null) {
      for (SQLForeignKey fk : foreignKeys) {
        registry.invalidateTable(fk.getCatName(), fk.getPktable_db(), fk.getPktable_name());
      }
    }
  }

  private void handleCommitTxn(NotificationEvent event) throws ReflectiveOperationException {
    CommitTxnMessage msg = deserializer(event).getCommitTxnMessage(event.getMessage());
    List<String> dbs = msg.getDatabases();
    List<String> tbls = msg.getTables();
    if (dbs != null && tbls != null) {
      for (int i = 0; i < Math.min(dbs.size(), tbls.size()); i++) {
        registry.invalidateTable(event.getCatName(), dbs.get(i), tbls.get(i));
      }
    }
  }

  private void invalidateDatabase(NotificationEvent event) {
    if (event.getDbName() == null) {
      throw new IllegalArgumentException("No database name in " + event.getEventType() + " event");
    }
    registry.invalidateDatabase(event.getCatName(), event.getDbName());
  }

  private void invalidateTable(NotificationEvent event) {
    if (event.getDbName() == null || event.getTableName() == null) {
      throw new IllegalArgumentException("No table name in " + event.getEventType() + " event");
    }
    registry.invalidateTable(event.getCatName(), event.getDbName(), event.getTableName());
  }

  private static MessageDeserializer deserializer(NotificationEvent event) throws ReflectiveOperationException {
    return MessageFactory.getInstance(event.getMessageFormat()).getDeserializer();
  }
}
