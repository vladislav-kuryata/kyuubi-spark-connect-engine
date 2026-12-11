/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.kyuubi.engine.spark

import java.util.concurrent.atomic.AtomicBoolean

import scala.util.control.NonFatal

import org.apache.kyuubi.Logging
import org.apache.kyuubi.util.reflect.{DynFields, ReflectUtils}

/**
 * Reads the sessions that the Spark Connect service of the driver keeps. Spark Connect sessions
 * are never opened in the Kyuubi session manager of the engine, so this is the only place
 * that tells whether a client is around.
 *
 * The Connect classes are reached by reflection, as they are not on the compile classpath of
 * every Spark profile, and any `io.grpc` type of them is relocated by the Spark distribution
 * differently from the one of this module.
 */
class SparkConnectSessions(
    serviceClass: String = SparkConnectSessions.CONNECT_SERVICE_CLASS) extends Logging {

  private val warned = new AtomicBoolean(false)

  /** The number of live Spark Connect sessions, or None if they can not be read. */
  def activeSessionCount(): Option[Int] = {
    try {
      val service =
        DynFields.builder().impl(serviceClass, "MODULE$").buildChecked[AnyRef]().get(null)
      val manager = ReflectUtils.invokeAs[AnyRef](service, "sessionManager")
      Some(ReflectUtils.invokeAs[Iterable[AnyRef]](manager, "listActiveSessions").size)
    } catch {
      case NonFatal(e) =>
        if (warned.compareAndSet(false, true)) {
          warn("Failed to read the Spark Connect sessions, the engine will not idle out", e)
        }
        None
    }
  }
}

object SparkConnectSessions {
  val CONNECT_SERVICE_CLASS = "org.apache.spark.sql.connect.service.SparkConnectService$"
}

/**
 * Feeds the idle and fail-fast checks of the engine, which are written for Kyuubi sessions, with
 * the Spark Connect sessions. An engine with a Connect session is alive; once the last one is
 * gone the idle timeout counts from the last time one was seen. If the sessions can not be
 * read the engine is considered alive, since terminating a busy engine is the worse failure.
 */
class SparkConnectActivity(
    sessions: SparkConnectSessions,
    clock: () => Long = () => System.currentTimeMillis()) {

  @volatile private var lastSeenActive: Long = clock()

  /** One while a client has a session, so that the checks of the engine see a client. */
  def activeUserSessionCount: Int = sessions.activeSessionCount() match {
    case Some(0) => 0
    case _ => 1
  }

  /** The latest time a client was around, given the one of the Kyuubi sessions. */
  def latestActivity(latestKyuubiLogout: Long): Long = {
    if (activeUserSessionCount > 0) {
      lastSeenActive = clock()
    }
    math.max(latestKyuubiLogout, lastSeenActive)
  }
}
