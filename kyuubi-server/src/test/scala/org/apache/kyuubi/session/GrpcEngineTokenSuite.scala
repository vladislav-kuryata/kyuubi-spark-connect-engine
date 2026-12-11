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

package org.apache.kyuubi.session

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf

class GrpcEngineTokenSuite extends KyuubiFunSuite {

  test("the token is the same for the same secret, user and engine space") {
    assert(GrpcEngineToken.derive("s", "alice", "/space/a") ===
      GrpcEngineToken.derive("s", "alice", "/space/a"))
  }

  test("the token differs by secret, user and engine space") {
    val token = GrpcEngineToken.derive("s", "alice", "/space/a")
    assert(token !== GrpcEngineToken.derive("other", "alice", "/space/a"))
    assert(token !== GrpcEngineToken.derive("s", "bob", "/space/a"))
    assert(token !== GrpcEngineToken.derive("s", "alice", "/space/b"))
  }

  test("the user and the engine space can not be shifted into each other") {
    assert(GrpcEngineToken.derive("s", "ab", "c") !== GrpcEngineToken.derive("s", "a", "bc"))
  }

  test("a session can not choose the token of its engine") {
    val engineConf = KyuubiConf(false).set(GrpcEngineToken.TOKEN_KEY, "chosen-by-the-user")
    GrpcEngineToken.applyTo(engineConf, "derived")
    assert(engineConf.getOption(GrpcEngineToken.TOKEN_KEY).contains("derived"))
  }

  test("a missing secret is reported") {
    val conf = KyuubiConf(false)
      .set(KyuubiConf.INTERNAL_SECURITY_SECRET_PROVIDER.key, "simple")
    intercept[IllegalArgumentException](GrpcEngineToken.secret(conf))
    conf.set(KyuubiConf.INTERNAL_SECURITY_SECRET_PROVIDER_SIMPLE_SECRET.key, "x")
    assert(GrpcEngineToken.secret(conf) === "x")
  }

  test("an engine on a Spark that does not check the token is warned about") {
    Seq("3.5.10", "3.4.1").foreach { version =>
      val warnings = GrpcEngineToken.warningsFor(Some(version))
      assert(warnings.size === 1)
      assert(warnings.head.contains(version))
    }
    Seq("4.0.0", "4.0.5", "4.1.4", "5.0.0-SNAPSHOT").foreach { version =>
      assert(GrpcEngineToken.warningsFor(Some(version)).isEmpty)
    }
  }

  test("an unknown Spark version is not warned about") {
    assert(GrpcEngineToken.warningsFor(None).isEmpty)
    assert(GrpcEngineToken.warningsFor(Some("not-a-version")).isEmpty)
  }
}
