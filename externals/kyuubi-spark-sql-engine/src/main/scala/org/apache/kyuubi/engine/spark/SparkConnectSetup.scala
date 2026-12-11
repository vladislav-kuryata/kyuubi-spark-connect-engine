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

import scala.util.control.NonFatal

import org.apache.spark.SparkConf

import org.apache.kyuubi.{KyuubiException, Logging}
import org.apache.kyuubi.util.JavaUtils
import org.apache.kyuubi.util.reflect.{DynFields, ReflectUtils}

/**
 * Starts Spark Connect in the driver of the gRPC engine and reads back where it listens.
 *
 * Spark Connect is started by Spark itself, through its driver plugin, from the Spark configs
 * written here before the `SparkContext` is created. The Connect classes are only reached by
 * reflection, so the engine neither needs them to compile nor depends on the way a Spark
 * version exposes them.
 */
object SparkConnectSetup extends Logging {

  final val PLUGINS_KEY = "spark.plugins"
  final val BINDING_PORT_KEY = "spark.connect.grpc.binding.port"
  final val AUTHENTICATE_TOKEN_KEY = "spark.connect.authenticate.token"
  final val AUTHENTICATE_TOKEN_ENV = "SPARK_CONNECT_AUTHENTICATE_TOKEN"

  final val CONNECT_PLUGIN_CLASS = "org.apache.spark.sql.connect.SparkConnectPlugin"
  final val CONNECT_SERVICE_CLASS = "org.apache.spark.sql.connect.service.SparkConnectService$"

  /**
   * The Spark configs that make the driver start Spark Connect, keeping what the deployment set.
   * The port is ephemeral unless chosen, since engines of different users share a host.
   */
  def sparkConfOverrides(sparkConf: SparkConf): Seq[(String, String)] = {
    val plugins = sparkConf.get(PLUGINS_KEY, "").split(",").map(_.trim).filter(_.nonEmpty)
    val pluginOverride =
      if (plugins.contains(CONNECT_PLUGIN_CLASS)) Nil
      else Seq(PLUGINS_KEY -> (plugins :+ CONNECT_PLUGIN_CLASS).mkString(","))
    val portOverride =
      if (sparkConf.contains(BINDING_PORT_KEY)) Nil else Seq(BINDING_PORT_KEY -> "0")
    pluginOverride ++ portOverride
  }

  /**
   * Every call to the engine has to carry the token. Without one Spark Connect would listen
   * with no authentication at all, so the engine refuses to start instead.
   *
   * The config wins over the environment even when it is empty, as in Spark, whose interceptor
   * is built from the same lookup.
   */
  def requireAuthenticateToken(
      sparkConf: SparkConf,
      env: Map[String, String] = sys.env): Unit = {
    val token = sparkConf.getOption(AUTHENTICATE_TOKEN_KEY).orElse(env.get(AUTHENTICATE_TOKEN_ENV))
    if (!token.exists(_.nonEmpty)) {
      throw new KyuubiException(
        s"No Spark Connect token is configured. Set $AUTHENTICATE_TOKEN_KEY or the " +
          s"$AUTHENTICATE_TOKEN_ENV environment variable, the Kyuubi server does so when it " +
          "launches the engine. An engine without it would serve Spark Connect to anyone who " +
          "can reach its port.")
    }
  }

  /** The host and port clients reach Spark Connect on, once the plugin has started it. */
  def boundEndpoint(serviceClass: String = CONNECT_SERVICE_CLASS): (String, Int) = {
    try {
      val service =
        DynFields.builder().impl(serviceClass, "MODULE$").buildChecked[AnyRef]().get(null)
      (
        JavaUtils.findLocalInetAddress().getHostAddress,
        ReflectUtils.invokeAs[Int](service, "localPort"))
    } catch {
      case NonFatal(e) =>
        throw new KyuubiException(
          "Failed to read where Spark Connect listens. Spark Connect is started by " +
            s"$CONNECT_PLUGIN_CLASS, check that the spark-connect jar is on the classpath",
          e)
    }
  }
}
