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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.JavaUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.util.ReflectionUtils;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class NotificationEventPoll {
  private static final Logger LOG = LoggerFactory.getLogger(NotificationEventPoll.class);
  private static final AtomicBoolean inited = new AtomicBoolean(false);
  private static final AtomicReference<NotificationEventPoll> INSTANCE = new AtomicReference<>();

  Configuration conf;
  // called on the poll thread, as a Hive object is not to be shared between threads
  Supplier<EventUtils.NotificationFetcher> evFetcher;
  ScheduledExecutorService executorService;
  List<EventConsumer> eventConsumers = new ArrayList<>();
  ScheduledFuture<?> pollFuture;
  // written by the poll thread only
  volatile long lastCheckedEventId;
  // a sync not started yet, which later callers can share
  private Future<Void> pendingSync;
  private boolean metadataCacheEnabled;

  public static void initialize(Configuration conf) throws HiveException {
    if (!inited.getAndSet(true)) {
      try {
        INSTANCE.set(new NotificationEventPoll(conf));
      } catch (HiveException | RuntimeException err) {
        inited.set(false);
        throw err;
      }
    }
  }

  public static void shutdown() {
    // Should only be called for testing.
    if (inited.get()) {
      INSTANCE.getAndSet(null).stop();
      inited.set(false);
    }
  }

  private NotificationEventPoll(Configuration conf) throws HiveException {
    this(conf, null, null);
  }

  /**
   * @param fetcher the notification fetcher, or null for one on the metastore of conf
   * @param metastoreConf the settings of the metastore server, or null to ask the metastore of conf
   */
  @VisibleForTesting
  NotificationEventPoll(Configuration conf, Supplier<EventUtils.NotificationFetcher> fetcher,
      UnaryOperator<String> metastoreConf) throws HiveException {
    this.conf = conf;

    long pollInterval = HiveConf.getTimeVar(conf,
        HiveConf.ConfVars.HIVE_NOTFICATION_EVENT_POLL_INTERVAL, TimeUnit.MILLISECONDS);
    if (pollInterval <= 0) {
      LOG.debug("Non-positive poll interval configured, notification event polling disabled");
      return;
    }

    initConsumers(conf);
    // the HS2 metadata cache by events is on when its consumer is listed
    metadataCacheEnabled = eventConsumers.stream().anyMatch(MetadataCacheEventConsumer.class::isInstance);
    if (eventConsumers.isEmpty()) {
      LOG.debug("No event consumers configured, notification event polling disabled");
      return;
    }

    HiveConf hiveConf = conf instanceof HiveConf hc ? hc : new HiveConf(conf, NotificationEventPoll.class);
    evFetcher = fetcher != null ? fetcher : () -> newFetcher(hiveConf);
    try {
      lastCheckedEventId = evFetcher.get().getCurrentNotificationEventId();
    } catch (IOException e) {
      throw new HiveException("Could not read the latest notification event id", e);
    }
    LOG.info("Initializing lastCheckedEventId to {}", lastCheckedEventId);
    if (metadataCacheEnabled) {
      metadataCacheEnabled = enableMetadataCache(
          metastoreConf != null ? metastoreConf : key -> getMetastoreConf(hiveConf, key));
    }
    if (eventConsumers.isEmpty()) {
      LOG.info("The HS2 metadata cache by events is disabled and no other event consumer is configured, " +
          "notification event polling disabled");
      return;
    }

    // Start the scheduled poll task
    ThreadFactory threadFactory =
        new ThreadFactoryBuilder()
            .setDaemon(true)
            .setNameFormat("NotificationEventPoll %d")
            .build();
    executorService = Executors.newSingleThreadScheduledExecutor(threadFactory);
    pollFuture = executorService.scheduleAtFixedRate(new Poller(),
        pollInterval, pollInterval, TimeUnit.MILLISECONDS);
  }

  /** Initializes the list of event handlers. */
  private void initConsumers(Configuration conf) throws HiveException {
    String[] consumerClassNames = conf.getStrings(HiveConf.ConfVars.HIVE_NOTFICATION_EVENT_CONSUMERS.varname);
    if (consumerClassNames == null) {
      return;
    }
    for (String consumerClassName : consumerClassNames) {
      Class<?> consumerClass = loadConsumerClass(consumerClassName);
      eventConsumers.add((EventConsumer) ReflectionUtils.newInstance(consumerClass, conf));
    }
  }

  /**
   * Enables the HS2 metadata cache by events. When it cannot be, its consumer is dropped: it would have nothing
   * to invalidate, and the metastore may be unable to serve the events at all, as a client for a REST catalog is,
   * so polling for this consumer only would fail every time.
   * @return whether the cache got enabled
   */
  private boolean enableMetadataCache(UnaryOperator<String> metastoreConf) {
    if (TableVersionRegistry.get().enable(conf, metastoreConf)) {
      return true;
    }
    eventConsumers.removeIf(MetadataCacheEventConsumer.class::isInstance);
    return false;
  }

  @VisibleForTesting
  void stop() {
    if (metadataCacheEnabled) {
      TableVersionRegistry.get().disable();
    }
    if (pollFuture != null) {
      pollFuture.cancel(true);
      pollFuture = null;
    }
    if (executorService != null) {
      executorService.shutdown();
      executorService = null;
    }
  }

  /**
   * Applies all the events up to the latest one in the metastore, waiting at most the timeout for it.
   * It runs on the poll thread, which has the HS2 metastore client: reading the notification log takes a
   * privilege the session users do not need to have. Calls waiting for one sync not started yet share it.
   * @return whether the events were applied up to the latest one when this was called
   */
  public static boolean syncToLatest(long timeoutMs) {
    NotificationEventPoll poll = INSTANCE.get();
    if (poll == null || poll.executorService == null) {
      return false;
    }
    try {
      poll.requestSync().get(timeoutMs, TimeUnit.MILLISECONDS);
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (Exception e) {
      LOG.warn("Could not apply the notification events up to the latest one within {} ms", timeoutMs, e);
      return false;
    }
  }

  @VisibleForTesting
  synchronized Future<Void> requestSync() {
    if (pendingSync == null) {
      pendingSync = executorService.submit(() -> {
        synchronized (this) {
          // a caller from now on needs the latest event id read after this point
          pendingSync = null;
        }
        long latest = evFetcher.get().getCurrentNotificationEventId();
        if (latest > lastCheckedEventId) {
          processEvents();
        }
        if (lastCheckedEventId < latest) {
          throw new IllegalStateException("Events applied up to " + lastCheckedEventId + ", latest is " + latest);
        }
        return null;
      });
    }
    return pendingSync;
  }

  /**
   * Passes the events since the last one checked to the consumers. To be run on the poll thread only.
   * @throws IOException if the events could not be read; then the next run tries again
   */
  @VisibleForTesting
  int processEvents() throws IOException {
    int eventsProcessed = 0;
    EventUtils.NotificationFetcher fetcher = evFetcher.get();
    try {
      // Get any new notification events that have been since the last time we checked,
      // And pass them on to the event handlers.
      EventUtils.NotificationEventIterator evIter =
          new EventUtils.NotificationEventIterator(fetcher, lastCheckedEventId, 0, "*", null);

      while (evIter.hasNext()) {
        NotificationEvent event = evIter.next();
        LOG.debug("Event: {}", event);
        for (EventConsumer eventConsumer : eventConsumers) {
          try {
            eventConsumer.accept(event);
          } catch (Exception err) {
            LOG.error("Error processing notification event {}", event, err);
          }
        }
        eventsProcessed++;
        lastCheckedEventId = event.getEventId();
      }
    } catch (IOException | RuntimeException err) {
      // the iterator wraps what the fetcher throws in a RuntimeException
      if (ExceptionUtils.indexOfType(err, IllegalStateException.class) < 0) {
        throw err;
      }
      // The client found ids missing after lastCheckedEventId: the cleaner removed events not read yet.
      // Going on from there would fail forever, so start again from the latest event.
      long latest = fetcher.getCurrentNotificationEventId();
      LOG.error("Notification events after {} are missing, continuing from {}", lastCheckedEventId, latest, err);
      lastCheckedEventId = latest;
      for (EventConsumer eventConsumer : eventConsumers) {
        eventConsumer.onEventsMissed();
      }
    }
    LOG.debug("Processed {} notification events", eventsProcessed);
    return eventsProcessed;
  }

  private static String getMetastoreConf(HiveConf conf, String key) {
    try {
      return Hive.get(conf).getMSC().getConfigValue(key, "");
    } catch (Exception e) {
      throw new IllegalStateException("Could not read " + key + " from the metastore", e);
    }
  }

  private static Class<?> loadConsumerClass(String className) throws HiveException {
    try {
      return JavaUtils.loadClass(className);
    } catch (ClassNotFoundException e) {
      throw new HiveException("Could not load the notification event consumer " + className, e);
    }
  }

  private static EventUtils.NotificationFetcher newFetcher(HiveConf conf) {
    try {
      // the configuration of the poll, not a default one: the metastore may be set in it only
      return new EventUtils.MSClientNotificationFetcher(Hive.get(conf));
    } catch (Exception e) {
      throw new IllegalStateException("Could not get the metastore client", e);
    }
  }

  class Poller implements Runnable {
    @Override
    public void run() {
      LOG.debug("Polling for notification events");
      try {
        processEvents();
      } catch (Exception err) {
        LOG.error("Error polling for notification events", err);
      }
    }
  }
}
