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
import java.security.SecureRandom
import java.util.Base64

import scala.util.Try

import org.apache.kyuubi.KyuubiException
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.HighAvailabilityConf.{HA_CLIENT_CLASS, HA_ZK_AUTH_DIGEST, HA_ZK_AUTH_TYPE}
import org.apache.kyuubi.ha.client.{AuthTypes, DiscoveryClient}
import org.apache.kyuubi.ha.client.zookeeper.ZookeeperDiscoveryClient
import org.apache.kyuubi.util.SemanticVersion

/**
 * The token that protects the Spark Connect port of an engine. Spark Connect checks one fixed
 * token on every call, so the engine is launched with it and the server presents it when it
 * proxies a call to that engine.
 *
 * Every launch of an engine gets a random token. It is kept in a ZooKeeper node of its own, that
 * only the identity of the servers can read, so the servers that did not launch the engine
 * find it there. It is not kept in the discovery node of the engine, which anyone can read, and
 * the engine does not get the credentials to read it.
 */
object GrpcEngineToken {

  final val TOKEN_KEY = "spark.connect.authenticate.token"

  final private val TOKEN_BYTES = 32
  final private val TOKEN_SPACE_SUFFIX = "_token"

  private lazy val random = new SecureRandom()

  def generate(): String = {
    val bytes = new Array[Byte](TOKEN_BYTES)
    random.nextBytes(bytes)
    Base64.getUrlEncoder.withoutPadding().encodeToString(bytes)
  }

  /**
   * Where the token of the engine of the engine space is kept. It is a space of its own, next
   * to the one of the engines, as the nodes of the latter can be read by anyone.
   */
  def tokenPath(engineSpace: String): String = {
    val segments = engineSpace.split("/").filter(_.nonEmpty)
    segments.headOption match {
      case Some(root) => ("" +: (root + TOKEN_SPACE_SUFFIX) +: segments.tail).mkString("/")
      case None => throw new IllegalArgumentException(s"Invalid engine space: $engineSpace")
    }
  }

  def publish(discoveryClient: DiscoveryClient, engineSpace: String, token: String): Unit =
    discoveryClient.createProtectedNode(tokenPath(engineSpace), token.getBytes(UTF_8))

  def read(discoveryClient: DiscoveryClient, engineSpace: String): String = {
    val path = tokenPath(engineSpace)
    if (discoveryClient.pathNonExists(path)) {
      throw new KyuubiException(
        s"No token found for the engine of $engineSpace, it was not launched by a gRPC " +
          "frontend of this Kyuubi deployment")
    }
    new String(discoveryClient.getData(path), UTF_8)
  }

  def remove(discoveryClient: DiscoveryClient, engineSpace: String): Unit = {
    val path = tokenPath(engineSpace)
    if (discoveryClient.pathExists(path)) discoveryClient.delete(path)
  }

  /**
   * The engines of this frontend authenticate the servers with a token that is only safe in a
   * ZooKeeper node nobody but the servers can read, so the discovery has to be a ZooKeeper
   * that authenticates the servers.
   */
  def validateStore(conf: KyuubiConf): Unit = {
    val clientClass = conf.get(HA_CLIENT_CLASS)
    if (!classOf[ZookeeperDiscoveryClient].getName.equals(clientClass)) {
      throw new IllegalArgumentException(
        "The gRPC frontend keeps the tokens of its engines in ZooKeeper, but " +
          s"${HA_CLIENT_CLASS.key} is $clientClass")
    }
    if (AuthTypes.withName(conf.get(HA_ZK_AUTH_TYPE)) == AuthTypes.NONE) {
      throw new IllegalArgumentException(
        s"The gRPC frontend needs an authenticated ZooKeeper to keep the tokens of its engines, " +
          s"set ${HA_ZK_AUTH_TYPE.key}")
    }
    if (AuthTypes.withName(conf.get(HA_ZK_AUTH_TYPE)) == AuthTypes.DIGEST &&
      conf.get(HA_ZK_AUTH_DIGEST).isEmpty) {
      throw new IllegalArgumentException(
        s"${HA_ZK_AUTH_DIGEST.key} is required by ${HA_ZK_AUTH_TYPE.key}=DIGEST")
    }
  }

  /**
   * Sets the token of the engine in its launch conf. It has to be set after the conf of the
   * session was applied, which is what keeps a session from choosing the token of its engine.
   * The digest credentials of the servers are withheld from the engine, as with them it could
   * read the tokens of the other engines.
   */
  def applyTo(engineConf: KyuubiConf, token: String): KyuubiConf = {
    engineConf.unset(HA_ZK_AUTH_DIGEST)
    engineConf.set(TOKEN_KEY, token)
  }

  // Spark Connect checks the token of a call since Spark 4.0, before that it ignores it
  final private val FIRST_SPARK_WITH_TOKEN_CHECK = "4.0"

  /**
   * What a client is told about an engine that does not check its token: its port accepts
   * whoever reaches it, which is not only Kyuubi. The version is all the server can learn
   * about the engine, it can not tell what the Spark of the engine does with the token.
   */
  def warningsFor(sparkVersion: Option[String]): Seq[String] = {
    sparkVersion.flatMap(v => Try(SemanticVersion(v)).toOption.map(v -> _)) match {
      case Some((version, parsed)) if parsed < FIRST_SPARK_WITH_TOKEN_CHECK =>
        Seq(s"Spark $version of this engine can not authenticate Spark Connect calls: the engine " +
          "serves anyone who can reach its port, not only Kyuubi. Use Spark " +
          s"$FIRST_SPARK_WITH_TOKEN_CHECK or later, or restrict access to the engine hosts.")
      case _ => Nil
    }
  }

}
