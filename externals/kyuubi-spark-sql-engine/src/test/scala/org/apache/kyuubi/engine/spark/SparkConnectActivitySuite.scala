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

import org.apache.kyuubi.KyuubiFunSuite

/** Stands in for the Spark Connect service, which has the same shape as the real one. */
object FakeConnectService {
  @volatile var sessionCount = 0
  def sessionManager: FakeSessionManager = new FakeSessionManager(sessionCount)
}

class FakeSessionManager(count: Int) {
  def listActiveSessions: Seq[AnyRef] = Seq.fill(count)(new Object)
}

class SparkConnectActivitySuite extends KyuubiFunSuite {

  private val fakeService = FakeConnectService.getClass.getName

  test("the sessions are read from the Connect service") {
    val sessions = new SparkConnectSessions(fakeService)
    FakeConnectService.sessionCount = 0
    assert(sessions.activeSessionCount() === Some(0))
    FakeConnectService.sessionCount = 3
    assert(sessions.activeSessionCount() === Some(3))
  }

  test("sessions that can not be read are None") {
    assert(new SparkConnectSessions("no.such.Service$").activeSessionCount().isEmpty)
  }

  test("an engine with a Connect session is a client, an unreadable one is kept alive") {
    FakeConnectService.sessionCount = 2
    assert(new SparkConnectActivity(new SparkConnectSessions(fakeService))
      .activeUserSessionCount === 1)
    FakeConnectService.sessionCount = 0
    assert(new SparkConnectActivity(new SparkConnectSessions(fakeService))
      .activeUserSessionCount === 0)
    assert(new SparkConnectActivity(new SparkConnectSessions("no.such.Service$"))
      .activeUserSessionCount === 1)
  }

  test("the idle time counts from the last time a Connect session was seen") {
    var now = 1000L
    FakeConnectService.sessionCount = 1
    val activity =
      new SparkConnectActivity(new SparkConnectSessions(fakeService), () => now)
    // while a session exists, the latest activity follows the clock
    now = 5000L
    assert(activity.latestActivity(0L) === 5000L)
    now = 9000L
    assert(activity.latestActivity(0L) === 9000L)
    // the session goes away: the idle time starts from the last time it was seen
    FakeConnectService.sessionCount = 0
    now = 20000L
    assert(activity.latestActivity(0L) === 9000L)
    // the closing of a Kyuubi session can be later
    assert(activity.latestActivity(12000L) === 12000L)
  }
}
