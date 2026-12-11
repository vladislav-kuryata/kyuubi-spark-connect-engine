<!--
- Licensed to the Apache Software Foundation (ASF) under one or more
- contributor license agreements.  See the NOTICE file distributed with
- this work for additional information regarding copyright ownership.
- The ASF licenses this file to You under the Apache License, Version 2.0
- (the "License"); you may not use this file except in compliance with
- the License.  You may obtain a copy of the License at
-
-   http://www.apache.org/licenses/LICENSE-2.0
-
- Unless required by applicable law or agreed to in writing, software
- distributed under the License is distributed on an "AS IS" BASIS,
- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
- See the License for the specific language governing permissions and
- limitations under the License.
-->

# Spark Connect

Kyuubi can serve [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) clients,
such as PySpark with `SparkSession.builder.remote(...)`. The Kyuubi server is the only endpoint
the client talks to: it authenticates the user, picks or launches the Spark engine of that user
and proxies the calls to it. This is experimental.

## Requirements

- The Spark Connect frontend is enabled with `kyuubi.frontend.protocols=GRPC`.
- The engine share level is `USER` or `CONNECTION`, the others are rejected at startup.
- The `spark-connect` jar matching the Spark distribution is on the classpath of the engine. Spark 4.0 and later
  ship it, for Spark 3.5 add `spark-connect_<scala version>-<spark version>.jar` to `$SPARK_HOME/jars`.
- A secret shared by the Kyuubi servers, see [Engine token](#engine-token).

## Server configuration

```properties
kyuubi.frontend.protocols=GRPC
kyuubi.frontend.grpc.bind.host=0.0.0.0
kyuubi.frontend.grpc.bind.port=10999

# TLS, both or none
kyuubi.frontend.grpc.ssl.cert.chain.path=/path/to/cert.pem
kyuubi.frontend.grpc.ssl.private.key.path=/path/to/key.pem

# Passwords are checked with the authentication provider, e.g. LDAP, JDBC or CUSTOM
kyuubi.authentication=LDAP

# Secret the engine tokens are derived from
kyuubi.internal.security.secret.provider=simple
kyuubi.internal.security.secret.provider.simple.secret=<a long random value>
```

## Connecting

The credentials travel in the connection string, the `=` of a Base64 value has to be percent-encoded:

```python
import base64, urllib.parse
from pyspark.sql import SparkSession

basic = "Basic " + base64.b64encode(b"alice:secret").decode()
url = "sc://kyuubi-host:10999/;use_ssl=true;user_id=alice;authorization=" + urllib.parse.quote(basic, safe="")
spark = SparkSession.builder.remote(url).getOrCreate()
spark.range(10).count()
```

When authentication is enabled the user comes from the credentials. A `user_id` that differs from it is rejected.
Without authentication the `user_id` of the request is trusted. With authentication but without TLS the server
logs a warning that the credentials travel in clear text.

## Engine token

Every engine listens for Spark Connect on its own port. The server launches it with a token,
`spark.connect.authenticate.token`, and presents it on each call it proxies, so the engine can not be
used by going around the server. The token is derived from the secret above, the user and the engine space,
hence every Kyuubi server of a high availability setup computes the same one, and it is neither stored nor published.
A session can not set it. The credentials the client gave to Kyuubi are not passed on to the engine.

The server does not start without the secret. The default secret provider reads it from ZooKeeper,
`simple` takes it from the configuration as above.

## Spark versions

| Spark | Engine startup | Token check of the engine port |
|-------|----------------|--------------------------------|
| 4.0 and later | yes | yes |
| 3.5 | yes, with the `spark-connect` jar added | no |

Spark 3.5 ignores the token, so the port of an engine on it serves whoever can reach it, not only Kyuubi.
The server logs a warning for such an engine and adds the same text to the warnings of the configuration calls
of the client, which PySpark shows as a `UserWarning`. Allow only the Kyuubi servers to reach the engine hosts there.

## Engine lifecycle

An engine stops after `kyuubi.session.engine.idle.timeout` without a Spark job. Open Spark Connect sessions
that run nothing do not keep it alive, and a client that comes back after that gets a new engine and a new session.
