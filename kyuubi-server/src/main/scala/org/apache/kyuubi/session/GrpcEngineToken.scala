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

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.service.authentication.EngineSecuritySecretProvider

/**
 * The token that protects the Spark Connect port of an engine. Spark Connect checks one fixed
 * token on every call, so the engine is launched with it and the server presents it when it
 * proxies a call to that engine.
 *
 * The token is derived from the secret that the Kyuubi servers share, the user and the engine
 * space, so every server computes the same token for the same engine without it ever being
 * stored or published in the engine discovery.
 */
object GrpcEngineToken {

  final val TOKEN_KEY = "spark.connect.authenticate.token"

  def derive(secret: String, user: String, engineSpace: String): String = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(secret.getBytes(UTF_8), "HmacSHA256"))
    mac.update(user.getBytes(UTF_8))
    mac.update(0.toByte)
    mac.update(engineSpace.getBytes(UTF_8))
    Base64.getUrlEncoder.withoutPadding().encodeToString(mac.doFinal())
  }

  /**
   * Sets the token of the engine in its launch conf. It has to be set after the conf of the
   * session was applied, which is what keeps a session from choosing the token of its engine.
   */
  def applyTo(engineConf: KyuubiConf, token: String): KyuubiConf = engineConf.set(TOKEN_KEY, token)

  /** The secret the tokens are derived from, failing when none is configured. */
  def secret(conf: KyuubiConf): String = EngineSecuritySecretProvider.create(conf).getSecret()
}
